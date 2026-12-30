"""Unix domain socket IPC server for the `agy-tg` bridge CLI."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import time
from collections.abc import Awaitable, Callable
from contextlib import AbstractContextManager, nullcontext
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from telegram import Bot
from telegram.error import BadRequest

from agy_bridge.core.store import SENDER_BOT_IPC, SessionStore
from agy_bridge.core.trace import TraceLogger, format_trace_fields, preview_text
from agy_bridge.core.workspace import (
    GENERAL_THREAD_ID,
    WorkspaceManager,
    resolve_topic_label,
)
from agy_bridge.telegram.helpers import (
    copy_messages_safe,
    create_forum_topic_safe,
    delete_messages_safe,
    extract_message_metadata,
    format_exception_text,
    infer_artifact_kind,
    markdown_to_telegram_html,
    send_artifact_safe,
    send_message_safe,
    split_text,
)

LOGGER = logging.getLogger("agy-bridge.ipc")
BOT_DELETE_MAX_AGE_SECONDS = 48 * 3600


def _iso_utc(ts: float | None) -> str | None:
    if ts is None:
        return None
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )


def _parse_positive_int_list(raw_ids: Any, field_name: str = "message_ids") -> list[int]:
    if not isinstance(raw_ids, list) or not raw_ids:
        raise ValueError(f"Missing non-empty {field_name} list")
    cleaned: list[int] = []
    for item in raw_ids:
        if isinstance(item, bool) or not isinstance(item, int) or item <= 0:
            raise ValueError(f"{field_name} must contain positive integers")
        cleaned.append(item)
    return sorted(set(cleaned))


def _parse_optional_positive_int(raw: Any, field_name: str) -> int | None:
    if raw is None:
        return None
    if isinstance(raw, bool) or not isinstance(raw, int) or raw <= 0:
        raise ValueError(f"{field_name} must be a positive integer")
    return raw


class BridgeIpcServer:
    """Accepts newline-delimited JSON bridge requests over a mode-0600 Unix socket."""

    def __init__(
        self,
        *,
        sock_path: Path,
        bot: Bot,
        chat_id: int,
        store: SessionStore,
        workspaces: WorkspaceManager,
        ensure_topic_fn: Callable[..., Path],
        record_sent_artifact_fn: Callable[[int, Path, int], None],
        record_sent_message_id_fn: Callable[[int, int], None] | None = None,
        simulate_quota_hold_fn: Callable[..., Awaitable[dict[str, Any]]] | None = None,
        message_exists_fn: Callable[[int], Awaitable[bool]] | None = None,
        get_topic_runtime_fn: Callable[[int], dict[str, Any]] | None = None,
        manage_idle_restart_fn: Callable[..., Awaitable[dict[str, Any]]] | None = None,
        track_in_flight_fn: Callable[[], AbstractContextManager[None]] | None = None,
        trace: TraceLogger | None = None,
    ) -> None:
        self.sock_path = sock_path
        self.bot = bot
        self.chat_id = chat_id
        self.store = store
        self.workspaces = workspaces
        self._ensure_topic = ensure_topic_fn
        self._record_sent_artifact = record_sent_artifact_fn
        self._record_sent_message_id = record_sent_message_id_fn
        self._simulate_quota_hold = simulate_quota_hold_fn
        self._message_exists_fn = message_exists_fn
        self._get_topic_runtime = get_topic_runtime_fn
        self._manage_idle_restart = manage_idle_restart_fn
        self._track_in_flight = track_in_flight_fn or nullcontext
        self._trace = trace
        self._server: asyncio.AbstractServer | None = None

    def _log_ipc(
        self,
        action: str,
        *,
        tid: int | None = None,
        level: int = logging.INFO,
        **fields: Any,
    ) -> None:
        if self._trace is not None:
            self._trace.log(
                "ipc", action, tid=tid, logger=LOGGER, level=level, **fields
            )
            return
        detail = format_trace_fields(tid=tid, **fields)
        LOGGER.log(level, "ipc %s%s", action, f" {detail}" if detail else "")

    async def start(self) -> None:
        self.sock_path.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.chmod(self.sock_path.parent, 0o700)
        except OSError:
            pass
        if self.sock_path.exists():
            self.sock_path.unlink()

        self._server = await asyncio.start_unix_server(
            self._handle_client, path=str(self.sock_path)
        )
        try:
            os.chmod(self.sock_path, 0o600)
        except OSError:
            pass
        LOGGER.info("Listening for bridge IPC requests on %s", self.sock_path)

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            try:
                await self._server.wait_closed()
            except Exception:
                pass
            self._server = None
        try:
            if self.sock_path.exists():
                self.sock_path.unlink()
        except OSError:
            pass

    async def _check_message_exists(self, msg_id: int) -> bool:
        if self._message_exists_fn is not None:
            return await self._message_exists_fn(int(msg_id))
        try:
            await self.bot.set_message_reaction(
                chat_id=self.chat_id,
                message_id=int(msg_id),
                reaction=[],
            )
            return True
        except BadRequest as exc:
            err = str(exc).lower()
            if (
                "message to react not found" in err
                or "message_id_invalid" in err
                or "message not found" in err
            ):
                return False
            return True
        except Exception:
            return True

    def resolve_thread_id(self, topic_hint: Any, cwd: str | None) -> int:
        if topic_hint not in (None, ""):
            raw = str(topic_hint).strip()
            if raw:
                if raw.casefold() == "general":
                    return GENERAL_THREAD_ID
                if raw.lstrip("-").isdigit():
                    return self.workspaces.normalize_thread_id(int(raw))
                matches = self.store.find_topics_by_label(raw)
                if len(matches) == 1:
                    return int(matches[0]["thread_id"])
                if len(matches) > 1:
                    matched_ids = ", ".join(str(m["thread_id"]) for m in matches)
                    raise ValueError(
                        f"Ambiguous topic label {raw!r} matches multiple topics ({matched_ids}); "
                        "specify a numeric thread_id instead"
                    )
                raise ValueError(f"Unknown topic: {raw!r}")

        if cwd:
            from_cwd = self.workspaces.thread_id_from_cwd(cwd)
            if from_cwd is not None:
                return from_cwd

        return GENERAL_THREAD_ID

    def _build_active_turns(
        self, thread_id: int | None = None
    ) -> list[dict[str, Any]]:
        rows = self.store.list_active_turns()
        if thread_id is not None:
            rows = [r for r in rows if r["thread_id"] == thread_id]
        topics_by_id = {t["thread_id"]: t for t in self.store.list_topics()}
        persisted_queues = self.store.list_topic_queues()
        now = time.time()
        items: list[dict[str, Any]] = []
        for row in rows:
            tid = row["thread_id"]
            topic_row = topics_by_id.get(tid)
            label = resolve_topic_label(
                tid, topic_row["label"] if topic_row else None
            )
            rt = (
                self._get_topic_runtime(tid)
                if self._get_topic_runtime is not None
                else None
            )
            busy = bool(rt["busy"]) if rt is not None else True
            queued_count = (
                int(rt["queued_count"])
                if rt is not None
                else len(persisted_queues.get(tid, ()))
            )
            started_at = float(row["started_at"])
            updated_at = float(row["updated_at"])
            items.append(
                {
                    "thread_id": tid,
                    "label": label,
                    "kind": row["kind"],
                    "steered": row["steered"],
                    "dispatched": row["dispatched"],
                    "busy": busy,
                    "status_msg_id": row["status_msg_id"],
                    "resume_count": row["resume_count"],
                    "queued_count": queued_count,
                    "started_at": started_at,
                    "started_at_iso": _iso_utc(started_at),
                    "updated_at": updated_at,
                    "updated_at_iso": _iso_utc(updated_at),
                    "elapsed_seconds": max(0.0, round(now - started_at, 1)),
                    "prompt_preview": preview_text(row.get("prompt") or "", 120),
                }
            )
        return items

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        with self._track_in_flight():
            await self._handle_client_impl(reader, writer)

    async def _handle_client_impl(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        resp: dict[str, Any] = {"ok": False, "error": "empty request"}
        t0 = time.monotonic()
        action = "unknown"
        log_tid: int | None = None
        summary: dict[str, Any] = {}
        try:
            raw = await asyncio.wait_for(reader.readline(), timeout=10.0)
            if not raw:
                return
            req = json.loads(raw.decode("utf-8"))
            if not isinstance(req, dict):
                raise ValueError("Payload must be a JSON object")

            action = str(req.get("action") or "send").strip()
            if action == "create_topic":
                raw_name = str(req.get("name") or "").strip()
                if not raw_name:
                    raise ValueError("Missing topic name")
                icon_color = req.get("icon_color")
                icon_custom_emoji_id = req.get("icon_custom_emoji_id")
                topic = await create_forum_topic_safe(
                    self.bot,
                    self.chat_id,
                    raw_name,
                    icon_color=int(icon_color) if icon_color is not None else None,
                    icon_custom_emoji_id=(
                        str(icon_custom_emoji_id).strip()
                        if icon_custom_emoji_id
                        else None
                    ),
                )
                thread_id = int(topic.message_thread_id)
                topic_name = str(topic.name or raw_name)
                self._ensure_topic(thread_id, label=topic_name)
                log_tid = thread_id
                summary = {"topic_name": preview_text(topic_name, 80)}
                resp = {
                    "ok": True,
                    "thread_id": thread_id,
                    "name": topic_name,
                }
            elif action == "list_topics":
                active_only = bool(req.get("active_only", False))
                active_ids = {r["thread_id"] for r in self.store.list_active_turns()}
                topics = []
                for topic in self.store.list_topics_with_stats():
                    item = dict(topic)
                    item["active"] = item["thread_id"] in active_ids
                    if active_only and not item["active"]:
                        continue
                    item["created_at_iso"] = _iso_utc(item.get("created_at"))
                    item["updated_at_iso"] = _iso_utc(item.get("updated_at"))
                    topics.append(item)
                active_count = sum(1 for t in topics if t["active"])
                summary = {
                    "count": len(topics),
                    "active_count": active_count,
                    "active_only": active_only,
                }
                resp = {
                    "ok": True,
                    "count": len(topics),
                    "active_count": active_count,
                    "topics": topics,
                }
            elif action == "list_active_turns":
                if req.get("topic") not in (None, ""):
                    thread_id: int | None = self.resolve_thread_id(
                        req.get("topic"), None
                    )
                else:
                    thread_id = None
                log_tid = thread_id
                active_turns = self._build_active_turns(thread_id=thread_id)
                summary = {
                    "count": len(active_turns),
                    "filtered": thread_id is not None,
                }
                resp = {
                    "ok": True,
                    "count": len(active_turns),
                    "active_turns": active_turns,
                }
            elif action == "list_messages":
                all_topics = bool(req.get("all_topics", False))
                if all_topics:
                    if req.get("topic") not in (None, ""):
                        raise ValueError("Cannot specify topic with all_topics=true")
                    thread_id: int | None = None
                else:
                    thread_id = self.resolve_thread_id(req.get("topic"), req.get("cwd"))
                log_tid = thread_id

                raw_limit = req.get("limit", 50)
                if raw_limit is None:
                    limit: int | None = None
                elif isinstance(raw_limit, bool) or not isinstance(raw_limit, int) or raw_limit <= 0:
                    raise ValueError("limit must be a positive integer or null")
                else:
                    limit = raw_limit

                before_id = _parse_optional_positive_int(req.get("before_id"), "before_id")
                after_id = _parse_optional_positive_int(req.get("after_id"), "after_id")
                raw_mids = req.get("message_ids")
                filter_ids = (
                    _parse_positive_int_list(raw_mids, "message_ids")
                    if raw_mids is not None
                    else None
                )
                sender = (
                    str(req["sender"]).strip()
                    if req.get("sender") not in (None, "")
                    else None
                )
                kind = (
                    str(req["kind"]).strip()
                    if req.get("kind") not in (None, "")
                    else None
                )
                search = (
                    str(req["search"]).strip()
                    if req.get("search") not in (None, "")
                    else None
                )
                full = bool(req.get("full", False))
                include_deleted = bool(req.get("include_deleted", False))
                verify_live = bool(req.get("verify_live", False))

                rows = self.store.list_messages(
                    thread_id=thread_id,
                    limit=limit,
                    before_id=before_id,
                    after_id=after_id,
                    message_ids=filter_ids,
                    sender=sender,
                    kind=kind,
                    search=search,
                    include_deleted=include_deleted,
                )
                missing_ids: list[int] = []
                if verify_live and rows:
                    for row in rows:
                        if row["deleted_at"] is None:
                            if not await self._check_message_exists(row["message_id"]):
                                missing_ids.append(row["message_id"])
                    if missing_ids:
                        deleted_now = time.time()
                        self.store.mark_messages_deleted(
                            missing_ids, deleted_at=deleted_now
                        )
                        missing_set = set(missing_ids)
                        if not include_deleted:
                            rows = [
                                r for r in rows if r["message_id"] not in missing_set
                            ]
                        else:
                            for r in rows:
                                if r["message_id"] in missing_set:
                                    r["deleted_at"] = deleted_now

                now = time.time()
                items: list[dict[str, Any]] = []
                for row in rows:
                    sent_at = float(row["sent_at"])
                    item: dict[str, Any] = {
                        "message_id": row["message_id"],
                        "thread_id": row["thread_id"],
                        "sender": row["sender"],
                        "kind": row["kind"],
                        "filename": row["filename"],
                        "media_group_id": row["media_group_id"],
                        "reply_to_message_id": row["reply_to_message_id"],
                        "preview": row["preview"],
                        "sent_at": sent_at,
                        "sent_at_iso": _iso_utc(sent_at),
                        "age_hours": max(0.0, round((now - sent_at) / 3600.0, 2)),
                        "edited_at": row["edited_at"],
                        "deleted_at": row["deleted_at"],
                        "copied_from_id": row["copied_from_id"],
                    }
                    if full:
                        item["text"] = row["full_text"]
                    items.append(item)

                summary = {
                    "count": len(items),
                    "all_topics": all_topics,
                    "verify_live": verify_live,
                }
                resp = {
                    "ok": True,
                    "thread_id": thread_id,
                    "count": len(items),
                    "verified_live": verify_live,
                    "newly_marked_deleted": missing_ids,
                    "messages": items,
                }
            elif action == "copy_messages":
                ids = _parse_positive_int_list(req.get("message_ids"), "message_ids")
                thread_id = self.resolve_thread_id(req.get("topic"), req.get("cwd"))
                log_tid = thread_id
                self._ensure_topic(thread_id)
                silent = bool(req.get("silent", False))
                source_refs = self.store.get_messages_by_ids(ids)
                copied_ids = await copy_messages_safe(
                    self.bot,
                    self.chat_id,
                    self.chat_id,
                    ids,
                    thread_id=thread_id,
                    disable_notification=silent,
                )
                if len(copied_ids) == len(ids):
                    for old_id, new_id in zip(ids, copied_ids):
                        old_ref = source_refs.get(old_id)
                        if old_ref is not None:
                            self.store.record_message(
                                new_id,
                                thread_id,
                                SENDER_BOT_IPC,
                                old_ref["preview"],
                                kind=old_ref.get("kind"),
                                filename=old_ref.get("filename"),
                                full_text=old_ref.get("full_text"),
                                copied_from_id=old_id,
                            )
                        else:
                            self.store.record_message(
                                new_id,
                                thread_id,
                                SENDER_BOT_IPC,
                                f"[copied from #{old_id}]",
                                copied_from_id=old_id,
                            )
                else:
                    for new_id in copied_ids:
                        self.store.record_message(
                            new_id,
                            thread_id,
                            SENDER_BOT_IPC,
                            "[copied]",
                            kind="copied",
                        )
                summary = {
                    "count": len(ids),
                    "copied": len(copied_ids),
                    "silent": silent,
                }
                resp = {
                    "ok": True,
                    "thread_id": thread_id,
                    "message_ids": copied_ids,
                }
            elif action == "delete_messages":
                ids = _parse_positive_int_list(req.get("message_ids"), "message_ids")
                refs = self.store.get_messages_by_ids(ids)
                now = time.time()
                too_old_ids = [
                    mid
                    for mid in ids
                    if mid in refs
                    and (now - float(refs[mid]["sent_at"])) >= BOT_DELETE_MAX_AGE_SECONDS
                ]
                too_old_set = set(too_old_ids)
                deletable_ids = [mid for mid in ids if mid not in too_old_set]
                if deletable_ids:
                    deleted = await delete_messages_safe(
                        self.bot, self.chat_id, deletable_ids
                    )
                    self.store.mark_messages_deleted(deletable_ids, deleted_at=now)
                else:
                    deleted = 0
                summary = {
                    "requested": len(ids),
                    "deleted": deleted,
                    "too_old": len(too_old_ids),
                }
                resp = {
                    "ok": True,
                    "deleted": deleted,
                    "message_ids": deletable_ids,
                    "too_old_ids": too_old_ids,
                }
                if too_old_ids:
                    resp["warning"] = (
                        f"Skipped {len(too_old_ids)} message(s) older than 48 hours "
                        "(Telegram Bot API cannot delete messages older than 48h)"
                    )
            elif action in ("send", "notify"):
                thread_id = self.resolve_thread_id(req.get("topic"), req.get("cwd"))
                log_tid = thread_id
                self._ensure_topic(thread_id)

                message = str(req.get("message") or "").strip()
                files = req.get("files") or []
                silent = bool(req.get("silent", False))

                if message:
                    for chunk in split_text(message):
                        sent = await send_message_safe(
                            self.bot,
                            self.chat_id,
                            thread_id,
                            markdown_to_telegram_html(chunk),
                            parse_mode="HTML",
                            disable_notification=silent,
                        )
                        if isinstance(getattr(sent, "message_id", None), int):
                            sent_meta = extract_message_metadata(sent)
                            self.store.record_message(
                                sent.message_id,
                                thread_id,
                                SENDER_BOT_IPC,
                                chunk,
                                kind="text",
                                full_text=chunk,
                                sent_at=sent_meta["sent_at"],
                            )
                            if self._record_sent_message_id is not None:
                                self._record_sent_message_id(thread_id, sent.message_id)

                def _record_ipc_file(msg: Any, file_path: Path) -> None:
                    meta = extract_message_metadata(msg, fallback_filename=file_path.name)
                    eff_kind = (
                        meta["kind"]
                        if meta["kind"] != "text"
                        else infer_artifact_kind(file_path)
                    )
                    self.store.record_message(
                        msg.message_id,
                        thread_id,
                        SENDER_BOT_IPC,
                        f"[file: {file_path.name}]",
                        kind=eff_kind,
                        filename=file_path.name,
                        sent_at=meta["sent_at"],
                    )
                    if self._record_sent_message_id is not None:
                        self._record_sent_message_id(thread_id, msg.message_id)

                files_sent = 0
                for raw_file in files:
                    fpath = Path(str(raw_file)).expanduser().resolve()
                    if not fpath.is_file():
                        raise FileNotFoundError(f"File not found: {raw_file}")
                    await send_artifact_safe(
                        self.bot,
                        self.chat_id,
                        thread_id,
                        fpath,
                        disable_notification=silent,
                        on_sent=lambda msg, p=fpath: _record_ipc_file(msg, p),
                    )
                    files_sent += 1
                    try:
                        st = fpath.stat()
                        self._record_sent_artifact(thread_id, fpath, st.st_mtime_ns)
                    except OSError:
                        pass

                summary = {
                    "chars": len(message),
                    "files_sent": files_sent,
                    "silent": silent,
                }
                resp = {"ok": True, "thread_id": thread_id, "files_sent": files_sent}
            elif action == "restart":
                if self._manage_idle_restart is None:
                    raise ValueError("restart is not configured")
                mode = str(req.get("mode") or "when_idle").strip().lower()
                if mode == "status":
                    res = await self._manage_idle_restart(
                        mode="status", exclude_self_in_flight=1
                    )
                elif mode == "cancel":
                    res = await self._manage_idle_restart(
                        mode="cancel", exclude_self_in_flight=1
                    )
                elif mode in ("when_idle", "schedule", "idle"):
                    notify = bool(req.get("notify", True))
                    notify_tids: list[int] = []
                    if notify:
                        raw_topics = req.get("topics")
                        if isinstance(raw_topics, list) and raw_topics:
                            for raw_t in raw_topics:
                                resolved = self.resolve_thread_id(raw_t, None)
                                if resolved not in notify_tids:
                                    notify_tids.append(resolved)
                        else:
                            notify_tids = [
                                self.resolve_thread_id(
                                    req.get("topic"), req.get("cwd")
                                )
                            ]
                    check_update = not bool(req.get("skip_update", False))
                    res = await self._manage_idle_restart(
                        mode="schedule",
                        notify_thread_ids=notify_tids,
                        check_update=check_update,
                        exclude_self_in_flight=1,
                    )
                    log_tid = notify_tids[0] if len(notify_tids) == 1 else None
                else:
                    raise ValueError(f"Unsupported restart mode: {mode!r}")
                summary = {
                    "mode": mode,
                    "pending": res.get("pending"),
                    "notify_count": len(res.get("notify_thread_ids") or ()),
                }
                resp = {"ok": True, **res}
            elif action == "simulate_quota_hold":
                if self._simulate_quota_hold is None:
                    raise ValueError("simulate_quota_hold is not configured")
                thread_id = self.resolve_thread_id(req.get("topic"), req.get("cwd"))
                log_tid = thread_id
                reset_in_seconds = max(
                    1.0, min(3600.0, float(req.get("reset_in_seconds", 60.0)))
                )
                prompt = str(
                    req.get("prompt")
                    or "[Interactive quota simulation] Confirm you resumed and list any messages the user queued while paused."
                )
                res = await self._simulate_quota_hold(
                    thread_id,
                    reset_in_seconds=reset_in_seconds,
                    prompt=prompt,
                )
                summary = {"reset_in_seconds": reset_in_seconds}
                resp = {"ok": True, **res}
            else:
                raise ValueError(f"Unknown action: {action}")

            elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
            self._log_ipc(
                action, tid=log_tid, ok=True, elapsed_ms=elapsed_ms, **summary
            )
        except Exception as exc:
            elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
            err_text = format_exception_text(exc)
            self._log_ipc(
                action,
                tid=log_tid,
                ok=False,
                elapsed_ms=elapsed_ms,
                error=err_text,
                level=logging.WARNING,
            )
            resp = {"ok": False, "error": err_text}
        finally:
            try:
                writer.write((json.dumps(resp) + "\n").encode("utf-8"))
                await writer.drain()
            except Exception:
                pass
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass
