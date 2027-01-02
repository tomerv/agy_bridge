#!/usr/bin/env python3
"""Async Telegram Forum <-> Google Antigravity CLI (agy) coordinator daemon."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import secrets
import signal
import socket
import sys
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any

os.environ.setdefault("PTB_TIMEDELTA", "1")

from telegram import InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import RetryAfter, TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    MessageHandler,
    MessageReactionHandler,
    PollAnswerHandler,
    filters,
)

from agy_bridge.agy.acp import AcpError
from agy_bridge.agy.context_usage import read_latest_transcript_context
from agy_bridge.agy.pricing import refresh_model_pricing
from agy_bridge.agy.runner import AgyRunner, AgyTurnResult
from agy_bridge.core.config import EX_CONFIG, BridgeConfig
from agy_bridge.core.ipc import BridgeIpcServer
from agy_bridge.core.quota_holds import QuotaHoldMixin
from agy_bridge.core.store import (
    SENDER_BOT_BRIDGE,
    SENDER_USER_COMMAND,
    SessionStore,
)
from agy_bridge.core.topic_state import (
    AUTO_RESUME_PROMPT,
    DEFAULT_QUOTA_AUTO_RESUME,
    MAX_AUTO_RESUME_ATTEMPTS,
    QueueItem,
    TopicQueue,
    TopicState,
    _html_to_preview,
    _PendingBatch,
    _queue_item_from_dict,
    _render_prompt_from_parts,
    is_quota_warning_candidate,
    parse_quota_exceeded,
)
from agy_bridge.core.trace import TraceLogger, preview_text
from agy_bridge.core.workspace import (
    GENERAL_THREAD_ID,
    WorkspaceManager,
    default_topic_label,
    resolve_topic_label,
)
from agy_bridge.telegram.commands import BOT_COMMANDS, BridgeCommandsMixin
from agy_bridge.telegram.context import TelegramContextMixin
from agy_bridge.telegram.formatters import (
    WeeklyQuotaCycle,
    build_weekly_quota_cycle,
    extract_inline_runtime_error,
    extract_weekly_reset_from_usage,
    format_pending_reactions_context,
    format_reboot_notice_html,
    format_turn_error_markdown,
    project_weekly_quota_cycle,
    read_boot_id,
    read_git_rev,
    read_uptime_str,
    read_watchdog_bootstatus,
    select_default_model_from_usage,
)
from agy_bridge.telegram.helpers import (
    edit_message_safe,
    extract_message_metadata,
    format_exception_text,
    infer_artifact_kind,
    markdown_to_telegram_html,
    record_retry_after,
    remaining_retry_wait,
    send_artifact_safe,
    send_message_safe,
    split_text,
)
from agy_bridge.telegram.inbound import BridgeInboundMixin
from agy_bridge.telegram.questions import (
    PendingQuestion,
    QuestionStore,
    format_question_answer,
    format_question_html,
    question_markup,
)
from agy_bridge.telegram.status_card import _TurnStatusUpdater

LOGGER = logging.getLogger("agy-bridge")


class AgyBridge(
    TelegramContextMixin,
    QuotaHoldMixin,
    BridgeCommandsMixin,
    BridgeInboundMixin,
):
    """Coordinator connecting Telegram Forum topics to isolated agy sessions."""

    def __init__(self, config: BridgeConfig) -> None:
        self.config = config
        self.trace = TraceLogger(config.trace_log_path)
        self.store = SessionStore(config.db_path)
        self.workspaces = WorkspaceManager(config.workspaces_dir)
        self.runner = AgyRunner(
            agy_bin=config.agy_bin,
            extra_args=config.agy_extra_args,
            sock_path=config.sock_path,
            use_acp=config.use_acp,
            acp_idle_timeout=config.acp_idle_timeout,
            trace=self.trace,
        )
        self.topics: dict[int, TopicState] = {}
        self._batches: dict[tuple[str, Any], _PendingBatch] = {}
        self._quota_timers: dict[int, asyncio.Task[None]] = {}
        self._update_check_task: asyncio.Task[None] | None = None
        self._started_at: float = time.monotonic()
        self._bridge_rev: str | None = read_git_rev(Path(__file__).resolve().parents[2])
        self._next_update_check_at: float | None = None
        self._quota_buffer_seconds: float = 15.0
        self._questions = QuestionStore()
        self._pending_topic_notes: dict[int, list[str]] = {}
        self._known_polls: dict[str, tuple[int, str, list[str]]] = {}
        self.bot_username = ""
        self._stop_event = asyncio.Event()
        self._idle_restart_pending: bool = False
        self._idle_restart_notify_tids: list[int] = []
        self._idle_restart_check_update: bool = True
        self._in_flight_ops: int = 0
        self._idle_restart_task: asyncio.Task[None] | None = None
        self._idle_restart_update_extra: dict[str, Any] | None = None
        self._restart_lock = asyncio.Lock()
        self._restarting: bool = False
        self._last_update_id: int | None = None
        raw_last = self.store.get_meta("last_update_id")
        if raw_last and raw_last.lstrip("-").isdigit():
            self._last_update_id = int(raw_last)

        builder = Application.builder().token(config.bot_token)
        if config.api_base.rstrip("/") != "https://api.telegram.org":
            base = config.api_base.rstrip("/")
            builder = builder.base_url(f"{base}/bot").base_file_url(f"{base}/file/bot")
        self.app: Application[Any, Any, Any, Any, Any, Any] = builder.build()
        self.ipc = BridgeIpcServer(
            sock_path=config.sock_path,
            bot=self.app.bot,
            chat_id=config.allowed_chat_id,
            store=self.store,
            workspaces=self.workspaces,
            ensure_topic_fn=self._ensure_topic_provisioned,
            record_sent_artifact_fn=self._record_sent_artifact,
            record_sent_message_id_fn=self._record_turn_ipc_message_id,
            simulate_quota_hold_fn=self._simulate_quota_hold,
            message_exists_fn=self._message_exists_in_telegram,
            get_topic_runtime_fn=self._get_topic_runtime,
            manage_idle_restart_fn=self._manage_idle_restart,
            track_in_flight_fn=self._track_in_flight,
            trace=self.trace,
        )
        self._register_handlers()

    def _log_action(
        self,
        event: str,
        /,
        *,
        tid: int | None = None,
        sid: str | None = None,
        level: int = logging.INFO,
        **fields: Any,
    ) -> None:
        """Record a unified bridge event in trace.jsonl and mirror it to LOGGER."""
        self.trace.log(
            "bridge", event, tid=tid, sid=sid, logger=LOGGER, level=level, **fields
        )

    def _register_handlers(self) -> None:
        for name, handler in (
            ("stop", self._on_cmd_stop),
            ("resume", self._on_cmd_resume),
            ("new", self._on_cmd_new),
            ("compact", self._on_cmd_compact),
            ("status", self._on_cmd_status),
            ("context", self._on_cmd_context),
            ("files", self._on_cmd_files),
            ("usage", self._on_cmd_usage),
            ("cost", self._on_cmd_cost),
            ("model", self._on_cmd_model),
            ("restart", self._on_cmd_restart),
            ("reboot", self._on_cmd_reboot),
        ):
            self.app.add_handler(CommandHandler(name, handler))
        self.app.add_handler(
            MessageHandler(
                filters.UpdateType.MESSAGE & filters.COMMAND,
                self._on_unknown_command,
            )
        )
        self.app.add_handler(CallbackQueryHandler(self._on_callback_query))
        self.app.add_handler(MessageReactionHandler(self._on_message_reaction))
        self.app.add_handler(PollAnswerHandler(self._on_poll_answer))
        self.app.add_handler(
            MessageHandler(
                filters.UpdateType.EDITED_MESSAGE & ~filters.COMMAND,
                self._on_edited_message,
            )
        )
        self.app.add_handler(
            MessageHandler(filters.UpdateType.MESSAGE & filters.ALL, self._on_message)
        )

    def _record_update_id(self, update: Update) -> None:
        uid = update.update_id
        if isinstance(uid, int) and (
            self._last_update_id is None or uid > self._last_update_id
        ):
            self._last_update_id = uid
            self.store.set_meta("last_update_id", str(uid))

    def _check_auth(self, update: Update) -> bool:
        self._record_update_id(update)
        user_id = update.effective_user.id if update.effective_user else None
        chat_id = update.effective_chat.id if update.effective_chat else None
        if (
            user_id == self.config.allowed_user_id
            and chat_id == self.config.allowed_chat_id
        ):
            return True
        LOGGER.warning(
            "Unauthorized update rejected (user_id=%s, chat_id=%s)",
            user_id,
            chat_id,
        )
        return False

    def _authorized_thread(self, update: Update) -> int | None:
        if not self._check_auth(update) or not update.effective_message:
            return None
        msg = update.effective_message
        tid = self.workspaces.normalize_thread_id(msg.message_thread_id)
        if isinstance(getattr(msg, "message_id", None), int):
            txt = str(getattr(msg, "text", None) or getattr(msg, "caption", None) or "[command]").strip()
            meta = extract_message_metadata(msg)
            self.store.record_message(
                msg.message_id,
                tid,
                SENDER_USER_COMMAND,
                txt,
                kind="text",
                full_text=txt,
                sent_at=meta["sent_at"],
            )
        return tid

    def _get_topic_state(self, thread_id: int) -> TopicState:
        tid = self.workspaces.normalize_thread_id(thread_id)
        state = self.topics.get(tid)
        if state is None:
            state = TopicState(thread_id=tid)
            state.worker_task = asyncio.create_task(self._topic_worker(state))
            self.topics[tid] = state
        return state

    def _ensure_topic_provisioned(
        self,
        thread_id: int,
        label: str | None = None,
        *,
        overwrite_label: bool = False,
    ) -> Path:
        tid = self.workspaces.normalize_thread_id(thread_id)
        was_missing = self.store.get_topic(tid) is None
        ws = self.workspaces.ensure_workspace(tid, label=label)
        self.store.upsert_topic(tid, ws, label=label, overwrite_label=overwrite_label)
        if was_missing:
            self._log_action(
                "topic_provisioned",
                tid=tid,
                label=label,
                overwrite_label=overwrite_label,
            )
        return ws

    def _apply_topic_label(
        self, thread_id: int, label: str | None, *, authoritative: bool = False
    ) -> None:
        clean = label.strip() if isinstance(label, str) and label.strip() else ""
        if not clean:
            return
        tid = self.workspaces.normalize_thread_id(thread_id)
        existing = self.store.get_topic(tid)
        if existing is not None:
            existing_lbl = str(existing.get("label") or "").strip()
            default_lbl = default_topic_label(tid)
            if (
                (authoritative or not existing_lbl or existing_lbl == default_lbl)
                and clean != existing_lbl
            ):
                self.store.update_label(tid, clean)
                self._log_action(
                    "topic_label_updated",
                    tid=tid,
                    label=clean,
                    authoritative=authoritative,
                )
        else:
            self._ensure_topic_provisioned(
                tid, label=clean, overwrite_label=authoritative
            )

    def _get_topic_runtime(self, thread_id: int) -> dict[str, Any]:
        state = self.topics.get(int(thread_id))
        if state is None:
            return {"busy": False, "queued_count": 0}
        return {
            "busy": bool(state.turn_busy),
            "queued_count": state.queue.qsize(),
            "active_kind": state.active_kind,
        }

    def _record_sent_artifact(
        self, thread_id: int, file_path: Path, mtime_ns: int
    ) -> None:
        state = self.topics.get(thread_id)
        if state and state.turn_busy:
            state.sent_artifacts_this_turn.add((file_path, mtime_ns))

    def _record_turn_ipc_message_id(self, thread_id: int, message_id: int) -> None:
        state = self.topics.get(thread_id)
        if state and state.turn_busy:
            state.ipc_msg_ids_this_turn.append(int(message_id))

    def _record_weekly_reset_from_usage(
        self, usage: dict[str, Any], *, now_ts: float | None = None
    ) -> WeeklyQuotaCycle | None:
        now = time.time() if now_ts is None else float(now_ts)
        extracted = extract_weekly_reset_from_usage(
            usage, self.config.primary_group_name
        )
        if extracted is None:
            return None
        group_name, reset_ts, reset_iso = extracted
        if reset_ts > now:
            self.store.set_weekly_quota_reset(
                group=group_name,
                reset_ts=reset_ts,
                reset_iso=reset_iso,
                observed_at=now,
            )
            return build_weekly_quota_cycle(group_name, reset_ts, reset_iso)
        # Server returned an already-elapsed reset timestamp (e.g. right at 100% after reset).
        # Save as anchor only if we don't already have a newer cached reset.
        cached = self.store.get_weekly_quota_reset()
        if cached is None or reset_ts > float(cached["reset_ts"]):
            self.store.set_weekly_quota_reset(
                group=group_name,
                reset_ts=reset_ts,
                reset_iso=reset_iso,
                observed_at=now,
            )
        return project_weekly_quota_cycle(
            group_name, reset_ts, now_ts=now, stale_fallback=False
        )

    async def _select_default_model(self) -> tuple[dict[str, Any], str | None]:
        try:
            usage = await self.runner.get_usage()
        except Exception as exc:
            LOGGER.warning(
                "Failed checking /usage for model selection: %s",
                format_exception_text(exc),
            )
            return self.config.preset_spec(self.config.default_preset), None
        self._record_weekly_reset_from_usage(usage)
        return select_default_model_from_usage(self.config, usage)

    async def _ensure_topic_model(
        self, thread_id: int, announce_fallback: bool = True
    ) -> dict[str, Any]:
        existing = self.store.get_topic_model(thread_id)
        if existing is not None:
            return existing
        spec, reason = await self._select_default_model()
        self.store.set_topic_model(thread_id, spec)
        self._log_action(
            "model_selected",
            tid=thread_id,
            model=spec.get("preset") or spec.get("model"),
            reason=reason,
        )
        if reason and announce_fallback:
            await self._send_html(
                thread_id,
                f"ℹ️ {html.escape(reason)} → using <b>{html.escape(spec['label'])}</b>.",
                disable_notification=True,
            )
        return spec

    def _model_picker_markup(self, thread_id: int) -> InlineKeyboardMarkup:
        rows: list[list[InlineKeyboardButton]] = []
        for idx, (key, preset) in enumerate(self.config.model_presets.items()):
            label = str(preset.get("label") or key)
            cb = f"setmodel:{thread_id}:{key}"
            if len(cb.encode("utf-8")) > 64:
                cb = f"setmodel_idx:{thread_id}:{idx}"
            rows.append([InlineKeyboardButton(label, callback_data=cb)])
        return InlineKeyboardMarkup(rows)

    async def _dismiss_topic_question(
        self, thread_id: int, note: str | None = None
    ) -> None:
        pq = self._questions.pop_for_topic(thread_id)
        if pq is None or pq.message_id is None:
            return
        updated_html = format_question_html(pq, answered_summary=note)
        try:
            await edit_message_safe(
                self.app.bot,
                self.config.allowed_chat_id,
                pq.message_id,
                updated_html,
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([]),
            )
            if note is not None:
                preview_txt = _html_to_preview(updated_html)
                self.store.record_message(
                    pq.message_id,
                    pq.thread_id,
                    "bot",
                    preview_txt,
                    kind="text",
                    full_text=preview_txt,
                    edited=True,
                )
        except Exception:
            pass

    async def _complete_question(
        self, cq: Any, pq: PendingQuestion, toast: str | None = None
    ) -> None:
        self._questions.pop(pq.token)
        answer_text = format_question_answer(pq)
        self._log_action(
            "question_answered",
            tid=pq.thread_id,
            count=len(pq.questions),
            answer=preview_text(answer_text, 80),
        )
        await cq.answer(toast or f"Selected: {answer_text[:50]}")
        updated_html = format_question_html(pq, answered_summary=answer_text)
        msg_id = pq.message_id or (cq.message.message_id if cq.message else None)
        if msg_id is not None:
            try:
                await edit_message_safe(
                    self.app.bot,
                    self.config.allowed_chat_id,
                    msg_id,
                    updated_html,
                    parse_mode="HTML",
                    reply_markup=InlineKeyboardMarkup([]),
                )
                preview_txt = _html_to_preview(updated_html)
                self.store.record_message(
                    msg_id,
                    pq.thread_id,
                    "bot",
                    preview_txt,
                    kind="text",
                    full_text=preview_txt,
                    edited=True,
                )
            except Exception:
                pass
        await self._enqueue_prompt(pq.thread_id, answer_text)

    def _record_sent_message(
        self,
        sent: Any,
        thread_id: int,
        sender: str,
        preview: str,
        *,
        kind: str | None = None,
        filename: str | None = None,
        full_text: str | None = None,
        edited: bool = False,
        turn_cost_id: int | None = None,
    ) -> None:
        msg_id = getattr(sent, "message_id", None)
        if isinstance(msg_id, int) and not isinstance(msg_id, bool):
            meta = extract_message_metadata(sent, fallback_filename=filename)
            eff_kind = meta["kind"] if meta["kind"] != "text" else (kind or "text")
            eff_filename = filename or meta["filename"]
            eff_full = (
                full_text
                if full_text is not None
                else (
                    meta["full_text"]
                    if meta["full_text"] is not None
                    else (preview if eff_kind == "text" else None)
                )
            )
            self.store.record_message(
                msg_id,
                thread_id,
                sender,
                preview,
                kind=eff_kind,
                filename=eff_filename,
                full_text=eff_full,
                media_group_id=meta["media_group_id"],
                sent_at=meta["sent_at"],
                edited=edited,
                edited_at=meta["edited_at"],
                turn_cost_id=turn_cost_id,
            )

    async def _retire_old_status_message(
        self, old_msg_id: int, fallback_text: str | None = None
    ) -> None:
        if remaining_retry_wait(self.config.allowed_chat_id) > 0:
            self.trace.log(
                "status", "status_retired", msg_id=old_msg_id, action="skipped_retry_wait"
            )
            return
        try:
            await self.app.bot.delete_message(
                chat_id=self.config.allowed_chat_id,
                message_id=old_msg_id,
            )
            self.store.mark_messages_deleted([old_msg_id])
            self.trace.log("status", "status_retired", msg_id=old_msg_id, action="deleted")
            return
        except RetryAfter as exc:
            wait = record_retry_after(self.config.allowed_chat_id, exc.retry_after)
            self.trace.log(
                "status",
                "status_retired",
                msg_id=old_msg_id,
                action="retry_after",
                retry_after=round(wait, 2),
            )
            return
        except Exception as exc:
            LOGGER.debug(
                "Could not delete superseded status message %s (%s)",
                old_msg_id,
                exc,
            )
        if not fallback_text:
            self.trace.log(
                "status", "status_retired", msg_id=old_msg_id, action="delete_failed"
            )
            return
        try:
            edited = await edit_message_safe(
                self.app.bot,
                self.config.allowed_chat_id,
                old_msg_id,
                fallback_text,
                parse_mode=None,
                retry_on_flood=False,
            )
            self.trace.log(
                "status",
                "status_retired",
                msg_id=old_msg_id,
                action="edited_fallback" if edited is not None else "delete_and_edit_failed",
            )
        except Exception:
            self.trace.log(
                "status",
                "status_retired",
                msg_id=old_msg_id,
                action="delete_and_edit_failed",
            )

    async def _send_plain(
        self,
        thread_id: int,
        text: str,
        *,
        disable_notification: bool = False,
        sender: str = SENDER_BOT_BRIDGE,
    ) -> Any:
        sent = await send_message_safe(
            self.app.bot,
            self.config.allowed_chat_id,
            thread_id,
            text,
            parse_mode=None,
            disable_notification=disable_notification,
        )
        self._record_sent_message(sent, thread_id, sender, text)
        return sent

    async def _send_html(
        self,
        thread_id: int,
        html_text: str,
        *,
        reply_markup: InlineKeyboardMarkup | None = None,
        disable_notification: bool = False,
        sender: str = SENDER_BOT_BRIDGE,
    ) -> Any:
        sent = await send_message_safe(
            self.app.bot,
            self.config.allowed_chat_id,
            thread_id,
            html_text,
            parse_mode="HTML",
            reply_markup=reply_markup,
            disable_notification=disable_notification,
        )
        self._record_sent_message(
            sent,
            thread_id,
            sender,
            _html_to_preview(html_text),
            kind="text",
            full_text=_html_to_preview(html_text),
        )
        return sent

    async def start(self) -> None:
        self._ensure_topic_provisioned(GENERAL_THREAD_ID, label="General")
        await self.app.initialize()
        me = await self.app.bot.get_me()
        self.bot_username = str(me.username or "")
        LOGGER.info("Connected as @%s (id=%s)", self.bot_username or "unknown", me.id)

        try:
            await self.app.bot.set_my_commands(BOT_COMMANDS)
        except TelegramError as exc:
            LOGGER.warning("setMyCommands failed (non-fatal): %s", exc)

        await self.ipc.start()
        pending_kind = await self._deliver_pending_startup_notice()
        await self._notify_if_host_rebooted(handled_reboot=(pending_kind == "reboot"))

        await self.app.start()
        assert self.app.updater is not None
        await self.app.updater.start_polling(
            poll_interval=0.0,
            timeout=self.config.poll_timeout,
            allowed_updates=[
                "message",
                "edited_message",
                "callback_query",
                "message_reaction",
                "poll_answer",
            ],
        )
        await self._resume_interrupted_work()
        if self.config.agy_update_check_interval > 0:
            self._update_check_task = asyncio.create_task(self._agy_update_check_loop())
        await self._stop_event.wait()

    async def _refresh_model_pricing(self) -> None:
        """Fetch live OpenRouter pricing into the shared JSON cache (non-fatal on failure)."""
        try:
            res = await refresh_model_pricing(timeout=15.0)
            self._log_action(
                "model_pricing_refresh",
                ok=res.ok,
                models_count=res.models_count,
                cache_path=res.cache_path,
                updated_at=res.updated_at,
                error=res.error,
                level=(logging.INFO if res.ok else logging.WARNING),
            )
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            err_text = format_exception_text(exc)
            LOGGER.warning("Periodic model pricing refresh failed: %s", err_text)
            self._log_action(
                "model_pricing_refresh",
                ok=False,
                error=err_text,
                level=logging.WARNING,
            )

    async def _agy_update_check_loop(self) -> None:
        """Periodically run `agy update`, recycle idle `agy acp`, and refresh model pricing."""
        interval = self.config.agy_update_check_interval
        if interval <= 0:
            return
        try:
            while not self._stop_event.is_set():
                self._next_update_check_at = time.monotonic() + interval
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=interval)
                    break
                except asyncio.TimeoutError:
                    pass
                except asyncio.CancelledError:
                    raise
                finally:
                    self._next_update_check_at = None
                if self._stop_event.is_set():
                    break
                try:
                    res = await self.runner.update_agy(
                        timeout=90.0, reason="periodic", recycle_acp=True
                    )
                    self._log_action(
                        "agy_update_check",
                        reason="periodic",
                        ok=res.ok,
                        updated=res.updated,
                        before_version=res.before_version,
                        after_version=res.after_version,
                        error=res.error,
                        level=(logging.INFO if res.ok else logging.WARNING),
                    )
                except asyncio.CancelledError:
                    raise
                except Exception as exc:
                    err_text = format_exception_text(exc)
                    LOGGER.warning("Periodic agy update check failed: %s", err_text)
                    self._log_action(
                        "agy_update_check",
                        reason="periodic",
                        ok=False,
                        error=err_text,
                        level=logging.WARNING,
                    )
                await self._refresh_model_pricing()
        finally:
            self._next_update_check_at = None

    @contextmanager
    def _track_in_flight(self) -> Iterator[None]:
        self._in_flight_ops += 1
        try:
            yield
        finally:
            self._in_flight_ops = max(0, self._in_flight_ops - 1)
            if self._in_flight_ops == 0:
                self._maybe_schedule_idle_restart()

    def _idle_restart_blockers(
        self, *, exclude_self_in_flight: int = 0
    ) -> dict[str, int]:
        quota_hold_tids = {h["thread_id"] for h in self.store.list_quota_holds()}
        active_tids = {int(r["thread_id"]) for r in self.store.list_active_turns()}
        queued_count = 0
        counted_queue_tids: set[int] = set()
        for tid, state in self.topics.items():
            if state.turn_busy or state.worker_active:
                active_tids.add(tid)
            if tid in quota_hold_tids:
                continue
            qlen = state.queue.qsize() + len(state.carried_prompts)
            if qlen > 0:
                queued_count += qlen
                counted_queue_tids.add(tid)
        for tid, raw_items in self.store.list_topic_queues().items():
            if tid in quota_hold_tids or tid in counted_queue_tids:
                continue
            if raw_items:
                queued_count += len(raw_items)
        return {
            "active_turns": len(active_tids),
            "queued_items": queued_count,
            "pending_batches": len(self._batches),
            "in_flight_ops": max(0, self._in_flight_ops - exclude_self_in_flight),
        }

    def _is_idle_for_restart(self, blockers: dict[str, int] | None = None) -> bool:
        effective = blockers if blockers is not None else self._idle_restart_blockers()
        return all(v == 0 for v in effective.values())

    @staticmethod
    def _format_idle_blockers(blockers: dict[str, int]) -> str:
        parts: list[str] = []
        active = int(blockers.get("active_turns") or 0)
        queued = int(blockers.get("queued_items") or 0)
        batches = int(blockers.get("pending_batches") or 0)
        in_flight = int(blockers.get("in_flight_ops") or 0)
        if active:
            parts.append(f"{active} active {'turn' if active == 1 else 'turns'}")
        if queued:
            parts.append(f"{queued} queued")
        if batches:
            parts.append(f"{batches} pending {'batch' if batches == 1 else 'batches'}")
        if in_flight:
            parts.append(f"{in_flight} in-flight {'op' if in_flight == 1 else 'ops'}")
        return ", ".join(parts) if parts else "restarting"

    def _format_pending_restart_summary(
        self, *, exclude_self_in_flight: int = 0
    ) -> str | None:
        if not self._idle_restart_pending:
            return None
        blockers = self._idle_restart_blockers(
            exclude_self_in_flight=exclude_self_in_flight
        )
        wait_part = (
            f"waiting on {self._format_idle_blockers(blockers)}"
            if not self._is_idle_for_restart(blockers)
            else "restarting now"
        )
        if self._idle_restart_notify_tids:
            labels: list[str] = []
            for tid in self._idle_restart_notify_tids:
                topic_row = self.store.get_topic(tid)
                labels.append(
                    resolve_topic_label(
                        tid, topic_row["label"] if topic_row else None
                    )
                )
            notify_part = "notifying " + ", ".join(labels)
        else:
            notify_part = "no post-restart notice"
        return f"pending when quiet ({wait_part} · {notify_part})"

    def _cancel_idle_restart_task(self) -> None:
        task = self._idle_restart_task
        if task is not None and not task.done() and task is not asyncio.current_task():
            task.cancel()
        self._idle_restart_task = None

    def _maybe_schedule_idle_restart(self) -> None:
        if not self._idle_restart_pending or self._stop_event.is_set() or self._restarting:
            return
        blockers = self._idle_restart_blockers()
        if not self._is_idle_for_restart(blockers):
            return
        if self._idle_restart_task is not None and not self._idle_restart_task.done():
            return
        self._idle_restart_task = asyncio.create_task(self._run_idle_restart())

    async def _run_idle_restart(self) -> None:
        try:
            await self._execute_idle_restart()
        except asyncio.CancelledError:
            return
        finally:
            if self._idle_restart_task is asyncio.current_task():
                self._idle_restart_task = None

    async def _manage_idle_restart(
        self,
        *,
        mode: str = "schedule",
        notify_thread_ids: Sequence[int] | None = None,
        check_update: bool = True,
        exclude_self_in_flight: int = 0,
    ) -> dict[str, Any]:
        if mode == "status":
            return {
                "pending": self._idle_restart_pending,
                "notify_thread_ids": list(self._idle_restart_notify_tids),
                "check_update": self._idle_restart_check_update,
                "blockers": self._idle_restart_blockers(
                    exclude_self_in_flight=exclude_self_in_flight
                ),
                "summary": self._format_pending_restart_summary(
                    exclude_self_in_flight=exclude_self_in_flight
                ),
            }
        if mode == "cancel":
            was_pending = self._idle_restart_pending
            self._idle_restart_pending = False
            self._idle_restart_notify_tids.clear()
            self._idle_restart_update_extra = None
            self._cancel_idle_restart_task()
            if was_pending:
                self._log_action("idle_restart_cancelled")
            return {
                "pending": False,
                "cancelled": was_pending,
                "notify_thread_ids": [],
                "blockers": self._idle_restart_blockers(
                    exclude_self_in_flight=exclude_self_in_flight
                ),
                "summary": None,
            }
        if mode != "schedule":
            raise ValueError(f"Unsupported restart mode: {mode!r}")

        already_pending = self._idle_restart_pending
        self._idle_restart_pending = True
        for raw_tid in notify_thread_ids or ():
            norm_tid = self.workspaces.normalize_thread_id(raw_tid)
            if norm_tid not in self._idle_restart_notify_tids:
                self._idle_restart_notify_tids.append(norm_tid)
        if not already_pending:
            self._idle_restart_check_update = bool(check_update)
        else:
            self._idle_restart_check_update = self._idle_restart_check_update or bool(
                check_update
            )
        blockers = self._idle_restart_blockers(
            exclude_self_in_flight=exclude_self_in_flight
        )
        self._log_action(
            "idle_restart_scheduled",
            already_pending=already_pending,
            notify_thread_ids=list(self._idle_restart_notify_tids),
            check_update=self._idle_restart_check_update,
            **blockers,
        )
        self._maybe_schedule_idle_restart()
        return {
            "pending": True,
            "already_pending": already_pending,
            "notify_thread_ids": list(self._idle_restart_notify_tids),
            "check_update": self._idle_restart_check_update,
            "blockers": blockers,
            "summary": self._format_pending_restart_summary(
                exclude_self_in_flight=exclude_self_in_flight
            ),
        }

    async def stop(self) -> None:
        self._stop_event.set()
        self._cancel_all_batches()
        if self._idle_restart_task is not None:
            if not self._idle_restart_task.done():
                self._idle_restart_task.cancel()
            try:
                await self._idle_restart_task
            except asyncio.CancelledError:
                pass
            self._idle_restart_task = None
        if self._update_check_task is not None:
            if not self._update_check_task.done():
                self._update_check_task.cancel()
            try:
                await self._update_check_task
            except asyncio.CancelledError:
                pass
            self._update_check_task = None
        for t in list(self._quota_timers.values()):
            if not t.done():
                t.cancel()
        if self._quota_timers:
            await asyncio.gather(
                *self._quota_timers.values(),
                return_exceptions=True,
            )
            self._quota_timers.clear()

        if self.app.updater is not None and self.app.updater.running:
            try:
                await self.app.updater.stop()
            except Exception:
                pass
        if self.app.running:
            try:
                await self.app.stop()
            except Exception:
                pass
        try:
            await self.app.shutdown()
        except Exception:
            pass

        await self.ipc.stop()

        for state in self.topics.values():
            if state.active_run is not None:
                state.active_run.cancel()
            if state.worker_task is not None and not state.worker_task.done():
                state.worker_task.cancel()
        if self.topics:
            await asyncio.gather(
                *(s.worker_task for s in self.topics.values() if s.worker_task is not None),
                return_exceptions=True,
            )
        await self.runner.stop()
        self._log_action("bridge_stopped")
        self.store.close()
        self.trace.close()

    def _sync_topic_queue(self, state: TopicState) -> None:
        """Persist in-memory follow-up queue unless shutting down or quota-held."""
        if (
            self._stop_event.is_set()
            or self.store.get_quota_hold(state.thread_id) is not None
        ):
            return
        from agy_bridge.core.topic_state import _queue_item_to_dict

        items: list[dict[str, Any]] = [
            _queue_item_to_dict(c) for c in state.carried_prompts if c.text
        ]
        items.extend(state.queue.snapshot())
        self.store.set_topic_queue(state.thread_id, items)

    async def _resume_interrupted_work(self) -> None:
        """Restore scheduled quota holds, interrupted turns, and persisted topic queues at startup."""
        quota_holds = {h["thread_id"]: h for h in self.store.list_quota_holds()}
        for tid, hold in quota_holds.items():
            if self._stop_event.is_set():
                return
            self._ensure_topic_provisioned(tid)
            if hold.get("auto_resume"):
                self._arm_quota_timer(tid, float(hold["reset_at"]))

        active_by_tid = {r["thread_id"]: r for r in self.store.list_active_turns()}
        queued_by_tid = self.store.list_topic_queues()
        for tid in sorted(set(active_by_tid) | set(queued_by_tid)):
            if tid in quota_holds or self._stop_event.is_set():
                continue
            self._ensure_topic_provisioned(tid)
            state = self._get_topic_state(tid)
            active = active_by_tid.get(tid)
            queued_raw = list(queued_by_tid.get(tid, ()))
            if active is not None:
                old_status_id = active.get("status_msg_id")
                if isinstance(old_status_id, int):
                    await self._retire_old_status_message(
                        old_status_id, "🔄 Interrupted by restart — resuming below."
                    )
                attempts = int(active.get("resume_count") or 0)
                if attempts >= MAX_AUTO_RESUME_ATTEMPTS:
                    self.store.clear_active_turn(tid)
                    self.store.set_topic_queue(tid, [])
                    self._log_action(
                        "auto_resume_exhausted",
                        tid=tid,
                        attempts=attempts,
                        level=logging.WARNING,
                    )
                    try:
                        await self._send_plain(
                            tid,
                            f"⚠️ Bridge restarted {attempts} times while running this turn; "
                            "stopped automatic retries. Please send a message to continue.",
                        )
                    except Exception as exc:
                        LOGGER.warning(
                            "Failed sending auto-resume exhaustion notice to topic %s: %s",
                            tid,
                            exc,
                        )
                    continue

                next_attempt = attempts + 1
                if active.get("outbox_snap") is not None:
                    state.pending_outbox_snap = active["outbox_snap"]

                if (
                    queued_raw
                    and queued_raw[0].get("kind") == "prompt"
                    and bool(queued_raw[0].get("steered"))
                ):
                    lead = queued_raw.pop(0)
                    lead_text = str(lead.get("text") or "")
                    self.store.upsert_active_turn(
                        tid,
                        kind="prompt",
                        prompt=lead_text,
                        steered=True,
                        dispatched=False,
                        status_msg_id=None,
                        outbox_snap=active.get("outbox_snap"),
                        resume_count=next_attempt,
                    )
                    resume_item = _queue_item_from_dict(tid, lead, waited_in_queue=True)
                    assert resume_item is not None
                    resume_item.steered = True
                    resume_item.resume_count = next_attempt
                    resume_item.resumed = True
                    mode = "steered"
                else:
                    self.store.bump_active_turn_resume(tid, next_attempt)
                    topic_row = self.store.get_topic(tid) or {}
                    conv_id = str(topic_row.get("conversation_id") or "").strip()
                    if active["kind"] == "compact":
                        resume_item = QueueItem(
                            kind="compact",
                            thread_id=tid,
                            text=str(active.get("prompt") or ""),
                            resume_count=next_attempt,
                            resumed=True,
                        )
                        mode = "compact"
                    elif active.get("dispatched") and conv_id:
                        resume_item = QueueItem(
                            kind="prompt",
                            thread_id=tid,
                            text=AUTO_RESUME_PROMPT,
                            resume_count=next_attempt,
                            resumed=True,
                        )
                        mode = "continue_session"
                    else:
                        resume_item = QueueItem(
                            kind="prompt",
                            thread_id=tid,
                            text=str(active.get("prompt") or ""),
                            steered=bool(active.get("steered")),
                            resume_count=next_attempt,
                            resumed=True,
                        )
                        mode = "replay_prompt"

                self.store.set_topic_queue(tid, queued_raw)
                self._log_action(
                    "auto_resume_enqueued",
                    tid=tid,
                    mode=mode,
                    attempt=next_attempt,
                    queued_followups=len(queued_raw),
                )
                try:
                    await self._send_plain(
                        tid,
                        "🔄 Bridge restarted while this topic was active — automatically resuming...",
                        disable_notification=True,
                    )
                except Exception as exc:
                    LOGGER.warning(
                        "Failed sending auto-resume notice to topic %s: %s", tid, exc
                    )
                await state.queue.put(resume_item)

            for raw_item in queued_raw:
                qitem = _queue_item_from_dict(tid, raw_item, waited_in_queue=True)
                if qitem is not None:
                    await state.queue.put(qitem)

    async def _deliver_pending_startup_notice(self) -> str | None:
        raw = self.store.get_meta("pending_startup_notice")
        if not raw:
            return None
        self.store.delete_meta("pending_startup_notice")
        try:
            info = json.loads(raw)
        except json.JSONDecodeError:
            return None
        if isinstance(info.get("thread_ids"), list):
            target_tids: list[int] = []
            for raw_tid in info["thread_ids"]:
                norm = self.workspaces.normalize_thread_id(raw_tid)
                if norm not in target_tids:
                    target_tids.append(norm)
        else:
            target_tids = [self.workspaces.normalize_thread_id(info.get("thread_id"))]
        kind = str(info.get("kind") or "restart")
        if kind == "reboot":
            msg = "✅ Reboot complete — bridge reconnected and ready."
        elif info.get("agy_updated"):
            before_v = str(info.get("agy_before") or "").strip()
            after_v = str(info.get("agy_after") or "").strip()
            if before_v and after_v and before_v != after_v:
                msg = f"✅ Bridge restarted and reconnected (updated agy {before_v} → {after_v})."
            elif after_v:
                msg = f"✅ Bridge restarted and reconnected (updated agy to {after_v})."
            else:
                msg = "✅ Bridge restarted and reconnected (updated agy)."
        elif info.get("agy_update_error"):
            err_raw = str(info.get("agy_update_error") or "").strip()
            first_line = (
                err_raw.splitlines()[0].strip()[:160] if err_raw else "unknown error"
            )
            msg = f"✅ Bridge restarted and reconnected (agy update check failed: {first_line})."
        else:
            msg = "✅ Bridge restarted and reconnected."
        if not target_tids:
            return kind
        sent_any = False
        for thread_id in target_tids:
            try:
                await self._send_plain(thread_id, msg)
                self._log_action("startup_notice_sent", tid=thread_id, kind=kind)
                sent_any = True
            except TelegramError as exc:
                LOGGER.warning(
                    "Failed to deliver startup notice to topic %s: %s", thread_id, exc
                )
        return kind if sent_any else None

    async def _notify_if_host_rebooted(self, *, handled_reboot: bool = False) -> bool:
        """Alert General when Linux boot_id changes outside a handled /reboot turn."""
        current_boot_id = read_boot_id()
        if not current_boot_id:
            return False
        prev_boot_id = self.store.get_meta("last_boot_id")
        if not prev_boot_id:
            # Seed silently on first run so deploying or fresh test DBs don't alert.
            self.store.set_meta("last_boot_id", current_boot_id)
            return False
        if prev_boot_id == current_boot_id:
            return False
        if handled_reboot:
            self.store.set_meta("last_boot_id", current_boot_id)
            return False

        bootstatus = read_watchdog_bootstatus()
        msg = format_reboot_notice_html(
            hostname=socket.gethostname(),
            uptime=read_uptime_str(),
            boot_id=current_boot_id,
            bootstatus=bootstatus,
        )
        try:
            await self._send_html(GENERAL_THREAD_ID, msg)
        except TelegramError as exc:
            LOGGER.warning("Failed to deliver host reboot alert: %s", exc)
            return False

        self.store.set_meta("last_boot_id", current_boot_id)
        self._log_action(
            "host_reboot_notified",
            tid=GENERAL_THREAD_ID,
            boot_id=current_boot_id[:8],
            prev_boot_id=prev_boot_id[:8],
            bootstatus=bootstatus,
        )
        return True

    async def _deliver_final_message(
        self,
        thread_id: int,
        status_msg_id: int | None,
        text: str,
        *,
        preview: str | None = None,
        parse_mode: str | None = "HTML",
        reply_markup: InlineKeyboardMarkup | None = None,
        turn_cost_id: int | None = None,
    ) -> int | None:
        """Send a new final message (fresh timestamp) and delete the status message if possible."""
        rec_preview = (
            preview
            if preview is not None
            else (_html_to_preview(text) if parse_mode == "HTML" else text)
        )
        sent = await send_message_safe(
            self.app.bot,
            self.config.allowed_chat_id,
            thread_id,
            text,
            parse_mode=parse_mode,
            reply_markup=reply_markup,
        )
        msg_id = getattr(sent, "message_id", None)
        out_id = msg_id if isinstance(msg_id, int) else None
        if out_id is not None:
            sent_meta = extract_message_metadata(sent)
            self.store.record_message(
                out_id,
                thread_id,
                "bot",
                rec_preview,
                kind="text",
                full_text=rec_preview,
                sent_at=sent_meta["sent_at"],
                turn_cost_id=turn_cost_id,
            )
        self._log_action(
            "final_send",
            tid=thread_id,
            msg_id=out_id,
            replaced_status_id=status_msg_id,
            chars=len(text),
            parse_mode=parse_mode,
            preview=preview_text(rec_preview, 100),
        )
        if status_msg_id is not None:
            await self._retire_old_status_message(status_msg_id)
        return out_id

    async def _dispatch_outbox_artifacts(
        self,
        thread_id: int,
        artifacts: list[Path],
        *,
        turn_cost_id: int | None = None,
    ) -> None:
        for artifact in artifacts:
            try:
                await send_artifact_safe(
                    self.app.bot,
                    self.config.allowed_chat_id,
                    thread_id,
                    artifact,
                    on_sent=lambda msg, p=artifact: self._record_sent_message(
                        msg,
                        thread_id,
                        "bot",
                        f"[file: {p.name}]",
                        kind=infer_artifact_kind(p),
                        filename=p.name,
                        turn_cost_id=turn_cost_id,
                    ),
                )
                try:
                    size_bytes: int | None = artifact.stat().st_size
                except OSError:
                    size_bytes = None
                self._log_action(
                    "artifact_sent",
                    tid=thread_id,
                    file=artifact.name,
                    kind=infer_artifact_kind(artifact),
                    size_bytes=size_bytes,
                )
            except Exception as exc:
                err_text = format_exception_text(exc)
                self._log_action(
                    "artifact_send_failed",
                    tid=thread_id,
                    file=artifact.name,
                    error=err_text,
                    level=logging.WARNING,
                )
                await self._send_html(
                    thread_id,
                    f"⚠️ Could not send <code>{html.escape(artifact.name)}</code>: {html.escape(err_text)}",
                )

    async def _deliver_question_turn(
        self,
        tid: int,
        status_msg_id: int | None,
        result: Any,
        new_artifacts: list[Path],
        *,
        turn_cost_id: int | None = None,
    ) -> None:
        await self._dismiss_topic_question(tid)
        tok = secrets.token_hex(4)
        preamble = result.final_text.strip()
        pq = PendingQuestion(
            token=tok,
            thread_id=tid,
            message_id=None,
            preamble=preamble,
            questions=result.pending_questions,
        )
        q_html = format_question_html(pq)
        if len(q_html) > 4000 and preamble:
            pre_chunks = split_text(preamble)
            pq.preamble = ""
            q_html = format_question_html(pq)
            for chunk_idx, pre_chunk in enumerate(pre_chunks):
                pre_html = markdown_to_telegram_html(pre_chunk)
                if chunk_idx == 0:
                    await self._deliver_final_message(
                        tid,
                        status_msg_id,
                        pre_html,
                        preview=pre_chunk,
                        turn_cost_id=turn_cost_id,
                    )
                    status_msg_id = None
                else:
                    sent_pre = await send_message_safe(
                        self.app.bot,
                        self.config.allowed_chat_id,
                        tid,
                        pre_html,
                        parse_mode="HTML",
                    )
                    self._record_sent_message(
                        sent_pre,
                        tid,
                        "bot",
                        pre_chunk,
                        turn_cost_id=turn_cost_id,
                    )

        q_markup = question_markup(pq)
        self._questions.register(pq)
        pq.message_id = await self._deliver_final_message(
            tid,
            None,
            q_html,
            reply_markup=q_markup,
            turn_cost_id=turn_cost_id,
        )
        self._log_action(
            "question_sent",
            tid=tid,
            count=len(result.pending_questions or ()),
            msg_id=pq.message_id,
        )
        if status_msg_id is not None:
            await self._retire_old_status_message(status_msg_id)
        await self._dispatch_outbox_artifacts(
            tid, new_artifacts, turn_cost_id=turn_cost_id
        )

    async def _topic_worker(self, state: TopicState) -> None:
        from agy_bridge.core.topic_state import _join_prompt_parts

        while True:
            try:
                item = await state.queue.get()
            except asyncio.CancelledError:
                break
            state.worker_active = True
            try:
                if item.kind == "new":
                    self._cancel_batch(("text", state.thread_id))
                    state.carried_prompts.clear()
                    state.carried_steered = None
                    self._sync_topic_queue(state)
                    self.store.clear_active_turn(state.thread_id)
                    old_conv = (self.store.get_topic(state.thread_id) or {}).get("conversation_id")
                    await self.runner.close_session(old_conv)
                    await self._dismiss_topic_question(state.thread_id)
                    self._pending_topic_notes.pop(state.thread_id, None)
                    self.store.clear_pending_reactions(state.thread_id)
                    self.store.clear_conversation_id(state.thread_id)
                    self._log_action("cmd_new_executed", tid=state.thread_id, old_conv=old_conv)
                    await self._send_html(
                        state.thread_id,
                        "✨ Started a fresh conversation for this topic. Workspace files and <code>MEMORY.md</code> were preserved.",
                    )
                elif item.kind == "compact":
                    conv_id = (self.store.get_topic(state.thread_id) or {}).get("conversation_id")
                    if not conv_id:
                        self._sync_topic_queue(state)
                        self._log_action("cmd_compact_noop", tid=state.thread_id)
                        await self._send_plain(
                            state.thread_id,
                            "No active conversation to compact in this topic yet.",
                        )
                    else:
                        prompt = f"/compact {item.text}".strip() if item.text else "/compact"
                        await self._execute_agy_turn(
                            state,
                            prompt,
                            thinking_status=(
                                "🔄 Resuming compaction..."
                                if item.resumed
                                else "🗜 Compacting conversation..."
                            ),
                            empty_success_msg="🗜 Conversation compacted.",
                            dispatch_outbox=False,
                            turn_kind="compact",
                            resume_count=item.resume_count,
                            raw_prompt=(
                                item.raw_prompt
                                if item.raw_prompt is not None
                                else item.text
                            ),
                            quota_auto_resume=item.quota_auto_resume,
                            quota_retry_count=item.quota_retry_count,
                            source_msgs=item.source_msgs,
                        )
                else:
                    extras = state.queue.drain_leading_prompts()
                    raw_items: list[QueueItem] = [*state.carried_prompts, item, *extras]
                    state.carried_prompts.clear()
                    steered_flag = (
                        state.carried_steered
                        if state.carried_steered is not None
                        else item.steered
                    )
                    state.carried_steered = None

                    active_items: list[QueueItem] = []
                    for it in raw_items:
                        if it.waited_in_queue and it.source_msgs:
                            kept, deleted_cnt = await self._prune_deleted_source_msgs(
                                it.source_msgs
                            )
                            if deleted_cnt > 0:
                                self._log_action(
                                    "queued_messages_pruned",
                                    tid=state.thread_id,
                                    deleted_count=deleted_cnt,
                                    remaining=len(kept),
                                )
                                if not kept:
                                    continue
                                it.source_msgs = kept
                                rendered = _render_prompt_from_parts(
                                    kept, text_prefix=it.text_prefix
                                )
                                if not rendered:
                                    continue
                                it.text = rendered
                                if it.raw_prompt is not None:
                                    it.raw_prompt = rendered
                        if it.text:
                            active_items.append(it)

                    if not active_items:
                        self._sync_topic_queue(state)
                        continue

                    combined_prompt = _join_prompt_parts([it.text for it in active_items])
                    resume_count = max(it.resume_count for it in active_items)
                    resumed = any(it.resumed for it in active_items)
                    quota_auto_resume = all(
                        it.quota_auto_resume for it in active_items
                    )
                    quota_retry_count = max(
                        it.quota_retry_count for it in active_items
                    )
                    raw_prompt = (
                        active_items[0].raw_prompt
                        if (
                            len(active_items) == 1
                            and active_items[0].raw_prompt is not None
                        )
                        else None
                    )
                    if len(active_items) == 1:
                        combined_source_msgs = [
                            dict(m) for m in active_items[0].source_msgs
                        ]
                        combined_text_prefix = active_items[0].text_prefix
                    elif all(
                        it.text_prefix is None
                        and it.source_msgs
                        and it.raw_prompt is None
                        for it in active_items
                    ):
                        combined_source_msgs = [
                            dict(m) for it in active_items for m in it.source_msgs
                        ]
                        combined_text_prefix = None
                    else:
                        combined_source_msgs = []
                        combined_text_prefix = None
                    pending_reactions = self.store.pop_pending_reactions(state.thread_id)
                    if pending_reactions:
                        rx_block = format_pending_reactions_context(pending_reactions)
                        if rx_block:
                            combined_prompt = (
                                f"{rx_block}\n\n{combined_prompt}"
                                if combined_prompt
                                else rx_block
                            )
                            if raw_prompt is not None:
                                raw_prompt = (
                                    f"{rx_block}\n\n{raw_prompt}"
                                    if raw_prompt
                                    else rx_block
                                )
                            if combined_source_msgs and combined_text_prefix is None:
                                prev_mc = str(
                                    combined_source_msgs[0].get("meta_context") or ""
                                ).strip()
                                combined_source_msgs[0]["meta_context"] = (
                                    f"{rx_block}\n{prev_mc}" if prev_mc else rx_block
                                )
                            elif combined_text_prefix is not None:
                                combined_text_prefix = (
                                    f"{rx_block}\n\n{combined_text_prefix}"
                                )
                    await self._execute_agy_turn(
                        state,
                        combined_prompt,
                        thinking_status="🔄 Resuming..." if resumed else "🧠 Thinking...",
                        empty_success_msg="✅ Done.",
                        dispatch_outbox=True,
                        steered=steered_flag,
                        turn_kind="prompt",
                        resume_count=resume_count,
                        raw_prompt=raw_prompt,
                        quota_auto_resume=quota_auto_resume,
                        quota_retry_count=quota_retry_count,
                        source_msgs=combined_source_msgs,
                        text_prefix=combined_text_prefix,
                    )
            except asyncio.CancelledError:
                break
            except Exception as exc:
                err_text = format_exception_text(exc)
                LOGGER.exception(
                    "Unhandled error in topic %s worker: %s", state.thread_id, err_text
                )
                try:
                    await self._send_plain(
                        state.thread_id,
                        f"⚠️ Internal bridge error: {err_text}\n\n💡 If this persists, run /restart to reset the service.",
                    )
                except Exception:
                    pass
            finally:
                state.worker_active = False
                state.turn_busy = False
                state.active_kind = None
                state.active_run = None
                state.active_started_at = None
                state.pending_cancel = False
                state.sent_artifacts_this_turn.clear()
                state.ipc_msg_ids_this_turn.clear()
                state.active_source_msg_ids.clear()
                state.active_wall_started_at = None
                self._maybe_schedule_idle_restart()

    async def _execute_agy_turn(
        self,
        state: TopicState,
        prompt: str,
        thinking_status: str,
        empty_success_msg: str,
        dispatch_outbox: bool,
        steered: bool = False,
        turn_kind: str = "prompt",
        resume_count: int = 0,
        raw_prompt: str | None = None,
        quota_auto_resume: bool = DEFAULT_QUOTA_AUTO_RESUME,
        quota_retry_count: int = 0,
        source_msgs: list[dict[str, Any]] | None = None,
        text_prefix: str | None = None,
    ) -> None:
        tid = state.thread_id
        state.sent_artifacts_this_turn.clear()
        state.ipc_msg_ids_this_turn.clear()
        source_msg_ids = [
            m["msg_id"]
            for m in (source_msgs or ())
            if isinstance(m, dict)
            and isinstance(m.get("msg_id"), int)
            and not isinstance(m.get("msg_id"), bool)
        ]
        state.active_source_msg_ids = set(source_msg_ids)
        state.active_wall_started_at = time.time()
        state.steered = False
        state.pending_cancel = False
        state.turn_busy = True
        state.active_kind = turn_kind
        state.active_started_at = time.monotonic()

        updater = _TurnStatusUpdater(self, state)
        before_snap: dict[Path, tuple[int, int]] = {}
        mid_turn_msg_ids: list[int] = []
        result: Any = None
        conv_id: str | None = None
        keep_active_turn = False

        try:
            ws = self._ensure_topic_provisioned(tid)
            if dispatch_outbox:
                if state.pending_outbox_snap is not None:
                    before_snap = state.pending_outbox_snap
                    state.pending_outbox_snap = None
                else:
                    before_snap = self.workspaces.snapshot_outbox(ws)

            self.store.upsert_active_turn(
                tid,
                kind=turn_kind,
                prompt=raw_prompt if raw_prompt is not None else prompt,
                steered=steered,
                dispatched=False,
                status_msg_id=None,
                outbox_snap=before_snap if dispatch_outbox else None,
                resume_count=resume_count,
            )
            self._sync_topic_queue(state)

            try:
                model_spec = await self._ensure_topic_model(tid, announce_fallback=True)
                conv_id = (self.store.get_topic(tid) or {}).get("conversation_id")

                effective_prompt = (
                    "[Mid-turn message sent by user while you were working — incorporate this and continue your in-progress task unless the user asked to stop or change direction]\n\n"
                    + prompt
                    if steered
                    else prompt
                )

                if state.pending_cancel:
                    state.pending_cancel = False
                    if state.steered:
                        state.steered = False
                        state.carried_prompts.append(
                            QueueItem(
                                kind="prompt",
                                thread_id=tid,
                                text=prompt,
                                steered=steered,
                                raw_prompt=raw_prompt,
                                source_msgs=[dict(m) for m in (source_msgs or ())],
                                text_prefix=text_prefix,
                                waited_in_queue=True,
                            )
                        )
                        if state.carried_steered is None:
                            state.carried_steered = steered
                        if dispatch_outbox:
                            state.pending_outbox_snap = before_snap
                        self._sync_topic_queue(state)
                        keep_active_turn = True
                        return
                    await self._deliver_final_message(
                        tid,
                        None,
                        "⏹ Stopped.",
                        parse_mode=None,
                    )
                    return

                async def _on_conv_id(new_cid: str) -> None:
                    self.store.set_conversation_id(tid, new_cid)

                def _on_start(h: Any) -> None:
                    state.active_run = h
                    if state.pending_cancel:
                        state.pending_cancel = False
                        h.cancel()
                    else:
                        self.store.mark_active_turn_dispatched(tid)

                async def _on_mid_turn_text(text: str, reason: str = "idle") -> None:
                    if state.pending_cancel or (
                        state.active_run is not None
                        and getattr(state.active_run, "cancelled", False)
                    ):
                        return
                    chunks = split_text(text)
                    if not chunks:
                        return
                    sent_ids: list[int] = []
                    for chunk in chunks:
                        sent = await send_message_safe(
                            self.app.bot,
                            self.config.allowed_chat_id,
                            tid,
                            markdown_to_telegram_html(chunk),
                            parse_mode="HTML",
                            disable_notification=True,
                        )
                        self._record_sent_message(sent, tid, "bot", chunk)
                        if isinstance(getattr(sent, "message_id", None), int):
                            sent_ids.append(sent.message_id)
                    mid_turn_msg_ids.extend(sent_ids)
                    self._log_action(
                        "mid_turn_send",
                        tid=tid,
                        msg_ids=sent_ids,
                        reason=reason,
                        chars=len(text),
                        chunks=len(chunks),
                        preview=preview_text(text, 100),
                    )
                    placeholder = (
                        None
                        if reason in ("tool", "subagent", "step_boundary")
                        else "⏳ Working..."
                    )
                    await updater.reset_below_mid_turn(placeholder)

                model_label = (model_spec or {}).get("preset") or (model_spec or {}).get("model")
                self._log_action(
                    "turn_start",
                    tid=tid,
                    sid=conv_id,
                    kind=turn_kind,
                    steered=steered,
                    model=model_label,
                    prompt_len=len(effective_prompt),
                )
                try:
                    result = await self.runner.run_turn(
                        prompt=effective_prompt,
                        workspace_dir=ws,
                        thread_id=tid,
                        conversation_id=conv_id,
                        model_spec=model_spec,
                        on_start=_on_start,
                        on_conversation_id=_on_conv_id,
                        on_progress=updater.on_progress,
                        on_mid_turn_text=_on_mid_turn_text,
                        thinking_status=thinking_status,
                    )
                except (AcpError, TimeoutError) as exc:
                    err_text = format_exception_text(exc)
                    LOGGER.warning("Turn failed in topic %s: %s", tid, err_text)
                    result = AgyTurnResult(
                        conversation_id=conv_id,
                        final_text="",
                        status="ERROR",
                        duration_seconds=max(
                            0.0,
                            time.monotonic() - (state.active_started_at or time.monotonic()),
                        ),
                        total_tokens=None,
                        error=err_text,
                        cancelled=False,
                        exit_code=1,
                    )
            finally:
                state.worker_active = False
                state.turn_busy = False
                state.active_kind = None
                state.active_run = None
                state.pending_cancel = False
                await updater.stop()

            if self._stop_event.is_set():
                keep_active_turn = True
                return

            status_msg_id = updater.status_msg_id
            elapsed_ms = round(
                (time.monotonic() - (state.active_started_at or time.monotonic())) * 1000,
                1,
            )
            result_cost = getattr(result, "cost_usd", None)
            self._log_action(
                "turn_end",
                tid=tid,
                sid=result.conversation_id,
                kind=turn_kind,
                status=result.status,
                exit_code=getattr(result, "exit_code", None),
                elapsed_ms=elapsed_ms,
                cancelled=result.cancelled,
                steered=state.steered,
                dispatched=getattr(result, "dispatched", True),
                model=getattr(result, "model", None),
                total_tokens=getattr(result, "total_tokens", None),
                token_usage=getattr(result, "token_usage", None),
                cost_usd=(result_cost.get("total_usd") if isinstance(result_cost, dict) else None),
                cost_breakdown=result_cost,
                final_len=len(result.final_text or ""),
                mid_turn_count=getattr(result, "delivered_mid_turn_count", 0),
                has_questions=bool(result.pending_questions),
                error=result.error,
            )
            turn_cost_id: int | None = None
            try:
                turn_cost_id = self.store.record_turn_cost(
                    thread_id=tid,
                    conversation_id=result.conversation_id or conv_id,
                    kind=turn_kind,
                    model=getattr(result, "model", None),
                    status=result.status,
                    duration_s=(
                        getattr(result, "duration_seconds", None)
                        if getattr(result, "duration_seconds", None) is not None
                        else elapsed_ms / 1000.0
                    ),
                    total_tokens=getattr(result, "total_tokens", None),
                    token_usage=getattr(result, "token_usage", None),
                    cost_usd=result_cost,
                )
                if turn_cost_id is not None:
                    pre_link_ids = [
                        *source_msg_ids,
                        *mid_turn_msg_ids,
                        *state.ipc_msg_ids_this_turn,
                    ]
                    if pre_link_ids:
                        self.store.link_messages_to_turn_cost(
                            turn_cost_id, pre_link_ids
                        )
            except Exception as exc:
                LOGGER.warning(
                    "Failed persisting turn cost for topic %s: %s",
                    tid,
                    format_exception_text(exc),
                )
            if result.conversation_id and result.conversation_id != conv_id:
                self.store.set_conversation_id(tid, result.conversation_id)

            effective_cid = result.conversation_id or conv_id
            ctx_used = getattr(result, "context_used", None)
            ctx_size = getattr(result, "context_size", None)
            try:
                if turn_kind == "compact" and not result.cancelled and not result.error:
                    tail_ctx = await asyncio.to_thread(
                        read_latest_transcript_context,
                        self.runner.brain_dir,
                        effective_cid,
                    )
                    if tail_ctx is not None and tail_ctx.just_compacted:
                        self.store.set_topic_context(
                            tid,
                            used=None,
                            size=ctx_size,
                            preserve_size=True,
                        )
                        self.runner.clear_session_context(
                            effective_cid, keep_size=True
                        )
                    elif ctx_used is not None or ctx_size is not None:
                        self.store.set_topic_context(
                            tid,
                            used=ctx_used,
                            size=ctx_size,
                            preserve_size=True,
                        )
                elif ctx_used is not None or ctx_size is not None:
                    self.store.set_topic_context(
                        tid,
                        used=ctx_used,
                        size=ctx_size,
                        preserve_size=True,
                    )
            except Exception as exc:
                LOGGER.warning(
                    "Failed persisting topic context for topic %s: %s",
                    tid,
                    format_exception_text(exc),
                )

            if result.cancelled and state.steered:
                state.steered = False
                if dispatch_outbox:
                    state.pending_outbox_snap = before_snap
                if not getattr(result, "dispatched", True):
                    state.carried_prompts.append(
                        QueueItem(
                            kind="prompt",
                            thread_id=tid,
                            text=prompt,
                            steered=steered,
                            raw_prompt=raw_prompt,
                            source_msgs=[dict(m) for m in (source_msgs or ())],
                            text_prefix=text_prefix,
                            waited_in_queue=True,
                        )
                    )
                    if state.carried_steered is None:
                        state.carried_steered = steered
                    self._sync_topic_queue(state)
                    keep_active_turn = True
                    if status_msg_id is not None:
                        await self._retire_old_status_message(
                            status_msg_id, "⚡ Incorporating your message..."
                        )
                    return
                keep_active_turn = True
                if status_msg_id is not None:
                    try:
                        await edit_message_safe(
                            self.app.bot,
                            self.config.allowed_chat_id,
                            status_msg_id,
                            "⚡ Incorporating your message...",
                            parse_mode=None,
                            retry_on_flood=False,
                        )
                    except Exception:
                        pass
                return

            if not result.cancelled:
                quota_hit = await self._check_quota_exceeded(
                    ws, model_spec, result.final_text or "", result.error
                )
                if quota_hit is not None:
                    reason_text, reset_at = quota_hit
                    had_work = bool(result.total_tokens) or (
                        getattr(result, "delivered_mid_turn_count", 0) > 0
                    )
                    await self._enter_quota_hold(
                        state,
                        kind=turn_kind,
                        raw_prompt=raw_prompt if raw_prompt is not None else prompt,
                        steered=steered,
                        had_work=had_work,
                        before_snap=before_snap if dispatch_outbox else None,
                        model_spec=model_spec,
                        status_msg_id=status_msg_id,
                        reason_text=reason_text,
                        reset_at=reset_at,
                        auto_resume=quota_auto_resume,
                        retry_count=quota_retry_count,
                        source_msgs=source_msgs,
                        text_prefix=text_prefix,
                    )
                    return

            if not result.cancelled and not result.error and result.final_text:
                inline_err = extract_inline_runtime_error(
                    result.final_text,
                    delivered_mid_turn_count=getattr(result, "delivered_mid_turn_count", 0),
                )
                if inline_err is not None:
                    result.error = inline_err
                    result.status = "ERROR"
                    result.final_text = ""

            new_artifacts = (
                self.workspaces.diff_outbox(
                    ws, before_snap, exclude_sent=state.sent_artifacts_this_turn
                )
                if dispatch_outbox and not result.cancelled
                else []
            )

            if not result.cancelled and result.pending_questions:
                await self._deliver_question_turn(
                    tid,
                    status_msg_id,
                    result,
                    new_artifacts,
                    turn_cost_id=turn_cost_id,
                )
                return

            if (
                not result.cancelled
                and not result.final_text
                and not result.error
                and not new_artifacts
                and getattr(result, "delivered_mid_turn_count", 0) > 0
            ):
                if status_msg_id is not None:
                    await self._retire_old_status_message(status_msg_id)
                return

            if result.cancelled:
                reply_raw = "⏹ Stopped." + (f"\n\n{result.final_text}" if result.final_text else "")
            elif result.final_text:
                reply_raw = result.final_text + (f"\n\n⚠️ {result.error}" if result.error else "")
            elif result.error:
                reply_raw = format_turn_error_markdown(result.status, result.error)
            elif new_artifacts:
                reply_raw = f"✅ Done (sending {len(new_artifacts)} file(s))."
            else:
                reply_raw = empty_success_msg

            chunks = split_text(reply_raw) or [empty_success_msg]
            await self._deliver_final_message(
                tid,
                status_msg_id,
                markdown_to_telegram_html(chunks[0]),
                preview=chunks[0],
                turn_cost_id=turn_cost_id,
            )

            for extra_chunk in chunks[1:]:
                sent_extra = await send_message_safe(
                    self.app.bot,
                    self.config.allowed_chat_id,
                    tid,
                    markdown_to_telegram_html(extra_chunk),
                    parse_mode="HTML",
                )
                self._record_sent_message(
                    sent_extra,
                    tid,
                    "bot",
                    extra_chunk,
                    turn_cost_id=turn_cost_id,
                )

            await self._dispatch_outbox_artifacts(
                tid, new_artifacts, turn_cost_id=turn_cost_id
            )
        except asyncio.CancelledError:
            keep_active_turn = True
            raise
        finally:
            state.ipc_msg_ids_this_turn.clear()
            state.active_source_msg_ids.clear()
            state.active_wall_started_at = None
            if not keep_active_turn and not self._stop_event.is_set():
                self.store.clear_active_turn(tid)


async def _run_bridge(config: BridgeConfig) -> int:
    bridge = AgyBridge(config)
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, bridge._stop_event.set)
        except NotImplementedError:
            pass
    try:
        await bridge.start()
    finally:
        await bridge.stop()
    return 0


def main() -> int:
    logging.basicConfig(
        level=os.environ.get("AGY_LOG_LEVEL", "INFO").upper(),
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    try:
        config = BridgeConfig.from_env()
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        return EX_CONFIG
    try:
        return asyncio.run(_run_bridge(config))
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
