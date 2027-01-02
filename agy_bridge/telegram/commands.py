"""Telegram slash command handlers and inline callback query handlers."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import time
from collections.abc import Sequence
from datetime import datetime
from pathlib import Path
from typing import Any

import psutil
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import ContextTypes

from agy_bridge.agy.context_usage import (
    inspect_conversation_context,
    read_latest_transcript_context,
    resolve_context_status,
)
from agy_bridge.core.store import SENDER_BOT_BRIDGE, SENDER_USER_COMMAND
from agy_bridge.core.topic_state import (
    QueueItem,
    _html_to_preview,
    _queue_item_to_dict,
)
from agy_bridge.core.workspace import GENERAL_THREAD_ID, resolve_topic_label
from agy_bridge.telegram.formatters import (
    DiskUsage,
    WeeklyQuotaCycle,
    build_weekly_quota_cycle,
    format_cost_html,
    format_context_html,
    format_duration_str,
    format_size,
    format_status_html,
    format_turn_cost_html,
    format_usage_html,
    format_usd,
    format_weekly_cycle_subtitle,
    project_weekly_quota_cycle,
    read_uptime_str,
    resolve_model_label,
)
from agy_bridge.telegram.helpers import (
    edit_message_safe,
    extract_message_metadata,
    extract_message_text,
    format_exception_text,
    infer_artifact_kind,
    remaining_retry_wait,
    send_artifact_safe,
    send_message_safe,
    split_text,
)
from agy_bridge.telegram.questions import format_question_html, question_markup

LOGGER = logging.getLogger("agy-bridge")

BOT_COMMANDS = [
    BotCommand("stop", "Abort the active agy run immediately (/stop all clears queue)"),
    BotCommand("resume", "Resume a paused quota hold immediately (with queued messages)"),
    BotCommand("new", "Start a fresh conversation in this topic (keeps files & MEMORY.md)"),
    BotCommand("compact", "Compact the current topic conversation history"),
    BotCommand("status", "Show system, bridge, agy/ACP versions, and topic status"),
    BotCommand("context", "Show current conversation context window usage and breakdown"),
    BotCommand("files", "List or re-send artifacts in this topic's outbox"),
    BotCommand("usage", "Show model quota usage (/usage raw for raw JSON)"),
    BotCommand("cost", "Show estimated API $ cost (cycle, 24h, 7d, 30d, topic, all)"),
    BotCommand("model", "View or switch the model / Orchestrator pair for this topic"),
    BotCommand("restart", "Restart the bridge now (/restart idle to wait until quiet, /restart cancel)"),
    BotCommand("reboot", "Reboot the machine hosting the service"),
]

_BOT_COMMAND_HTML_DESCRIPTIONS: dict[str, str] = {
    "new": "Start a fresh conversation in this topic (keeps files &amp; <code>MEMORY.md</code>)",
}

_IGNORED_DISK_FSTYPES = frozenset(
    {
        "squashfs",
        "iso9660",
        "udf",
        "autofs",
        "ramfs",
        "tmpfs",
        "devtmpfs",
        "overlay",
        "proc",
        "sysfs",
        "devpts",
        "cgroup",
        "cgroup2",
        "mqueue",
        "hugetlbfs",
        "debugfs",
        "tracefs",
        "securityfs",
        "pstore",
        "fusectl",
        "configfs",
        "efivarfs",
        "binfmt_misc",
        "rpc_pipefs",
        "nsfs",
    }
)
_IGNORED_DISK_DEVICE_PREFIXES = ("/dev/loop", "/dev/sr", "/dev/fd")
_IGNORED_DISK_MOUNT_PREFIXES = (
    "/snap/",
    "/var/lib/docker/",
    "/var/lib/containerd/",
    "/run/",
    "/proc/",
    "/sys/",
    "/dev/",
)
_IGNORED_DISK_MOUNTS = frozenset({"/boot/efi", "/snap"})


def _stat_dev(path: str | Path) -> int | None:
    """Return st_dev for a path, or None if unavailable (e.g. broken or mocked mounts)."""
    try:
        return os.stat(path).st_dev
    except OSError:
        return None


def _find_mountpoint(path: Path) -> str:
    """Resolve a path (or closest existing parent) to its filesystem mountpoint."""
    try:
        cur = path.resolve(strict=False)
    except OSError:
        cur = path
    while not cur.exists() and cur != cur.parent:
        cur = cur.parent
    cur_dev = _stat_dev(cur)
    if cur_dev is None:
        return str(cur)
    while cur != cur.parent:
        parent_dev = _stat_dev(cur.parent)
        if parent_dev is None or parent_dev != cur_dev:
            break
        cur = cur.parent
    return str(cur)


def _read_disk_usage(mountpoint: str) -> DiskUsage | None:
    """Query usage metrics for a mountpoint, skipping empty or unreadable mounts."""
    try:
        usage = psutil.disk_usage(mountpoint)
    except OSError:
        return None
    if usage.total <= 0:
        return None
    return DiskUsage(
        mountpoint=mountpoint,
        used_bytes=int(usage.used),
        total_bytes=int(usage.total),
        free_bytes=int(usage.free),
        pct=float(usage.percent),
    )


def collect_disk_usage(fallback_paths: Sequence[str | Path] = ()) -> list[DiskUsage]:
    """Collect deduplicated storage metrics for relevant physical mounts."""
    try:
        partitions = psutil.disk_partitions(all=False)
    except OSError:
        partitions = []

    candidates = [
        p
        for p in partitions
        if p.device
        and p.mountpoint
        and (p.fstype or "").lower() not in _IGNORED_DISK_FSTYPES
        and not p.device.startswith(_IGNORED_DISK_DEVICE_PREFIXES)
        and p.mountpoint not in _IGNORED_DISK_MOUNTS
        and not p.mountpoint.startswith(_IGNORED_DISK_MOUNT_PREFIXES)
    ]
    # Prefer '/' and shorter mountpoints so canonical mounts beat bind mounts when deduplicating.
    candidates.sort(key=lambda p: (0 if p.mountpoint == "/" else 1, len(p.mountpoint), p.mountpoint))

    results: list[DiskUsage] = []
    seen_devices: set[str] = set()
    seen_st_devs: set[int] = set()
    for part in candidates:
        if part.device in seen_devices:
            continue
        st_dev = _stat_dev(part.mountpoint)
        if st_dev is not None and st_dev in seen_st_devs:
            continue
        disk = _read_disk_usage(part.mountpoint)
        if disk is None:
            continue
        seen_devices.add(part.device)
        if st_dev is not None:
            seen_st_devs.add(st_dev)
        results.append(disk)

    if not results:
        seen_mounts: set[str] = set()
        for raw_path in [*fallback_paths, Path("/")]:
            mp = _find_mountpoint(Path(raw_path))
            if mp in seen_mounts:
                continue
            st_dev = _stat_dev(mp)
            if st_dev is not None and st_dev in seen_st_devs:
                continue
            disk = _read_disk_usage(mp)
            if disk is None:
                continue
            seen_mounts.add(mp)
            if st_dev is not None:
                seen_st_devs.add(st_dev)
            results.append(disk)

    results.sort(key=lambda d: (0 if d.mountpoint == "/" else 1, d.mountpoint))
    return results


class BridgeCommandsMixin:
    """Mixin implementing slash commands and interactive Telegram callback queries."""

    async def _on_cmd_stop(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is None:
            return
        clear_queue = " ".join(context.args).strip().lower() == "all"
        await self._cmd_stop(tid, clear_queue=clear_queue)

    async def _on_cmd_resume(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is None:
            return
        await self._cmd_resume(tid)

    async def _on_cmd_new(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is None:
            return
        await self._enqueue_control(tid, "new", "", update.effective_message)

    async def _on_cmd_compact(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is None:
            return
        await self._enqueue_control(
            tid, "compact", " ".join(context.args).strip(), update.effective_message
        )

    async def _enqueue_control(
        self, tid: int, kind: str, arg: str, msg: Any
    ) -> None:
        with self._track_in_flight():
            await self._enqueue_control_impl(tid, kind, arg, msg)

    async def _enqueue_control_impl(
        self, tid: int, kind: str, arg: str, msg: Any
    ) -> None:
        topic_label, label_auth = self._extract_topic_label_info(msg)
        self._ensure_topic_provisioned(tid, label=topic_label, overwrite_label=label_auth)
        msg_id = getattr(msg, "message_id", None)
        compact_source_msgs = (
            [{"msg_id": msg_id}]
            if kind == "compact" and isinstance(msg_id, int) and not isinstance(msg_id, bool)
            else []
        )
        hold = self.store.get_quota_hold(tid)
        if hold is not None:
            if kind == "new":
                self._cancel_quota_timer(tid)
                discarded = len(self.store.list_topic_queues().get(tid, ()))
                self.store.clear_quota_hold(tid)
                self.store.set_topic_queue(tid, [])
                now_hhmm = datetime.now().strftime("%H:%M")
                resolved_note = (
                    f"✨ <b>Hold cleared via /new at <code>{html.escape(now_hhmm)}</code></b>"
                    + (f" (discarded {discarded} queued message(s))." if discarded else ".")
                )
                await self._finalize_quota_hold_notice(hold, resolved_note)
                self._log_action(
                    "control_enqueued",
                    tid=tid,
                    kind=kind,
                    action="cleared_quota_hold",
                    discarded=discarded,
                )
            elif kind == "compact":
                existing = list(self.store.list_topic_queues().get(tid, ()))
                if any(item.get("kind") == "compact" for item in existing):
                    self._log_action(
                        "control_enqueued",
                        tid=tid,
                        kind=kind,
                        action="dedup_quota_hold",
                    )
                    await self._send_plain(
                        tid,
                        "🗜 /compact is already queued while quota resets.",
                        disable_notification=True,
                    )
                    return
                existing.append(
                    _queue_item_to_dict(
                        QueueItem(
                            kind="compact",
                            thread_id=tid,
                            text=arg,
                            source_msgs=[dict(m) for m in compact_source_msgs],
                        )
                    )
                )
                self.store.set_topic_queue(tid, existing)
                self._log_action(
                    "control_enqueued",
                    tid=tid,
                    kind=kind,
                    action="queued_quota_hold",
                )
                await self._send_plain(
                    tid,
                    "🗜 Queued /compact — will run after quota resets.",
                    disable_notification=True,
                )
                return

        state = self._get_topic_state(tid)
        if kind == "compact":
            if state.active_kind == "compact":
                self._log_action(
                    "control_enqueued",
                    tid=tid,
                    kind=kind,
                    busy=state.turn_busy,
                    active_kind=state.active_kind,
                    action="dedup_active",
                )
                await self._send_plain(
                    tid,
                    "🗜 Compaction is already in progress.",
                    disable_notification=True,
                )
                return
            if state.queue.has_kind("compact"):
                self._log_action(
                    "control_enqueued",
                    tid=tid,
                    kind=kind,
                    busy=state.turn_busy,
                    active_kind=state.active_kind,
                    action="dedup_queued",
                )
                await self._send_plain(
                    tid,
                    "🗜 /compact is already queued after the current turn.",
                    disable_notification=True,
                )
                return
        busy_or_queued = state.turn_busy or not state.queue.empty()
        ctrl_action = "queued" if busy_or_queued else "immediate"
        self._log_action(
            "control_enqueued",
            tid=tid,
            kind=kind,
            busy=state.turn_busy,
            active_kind=state.active_kind,
            action=ctrl_action,
        )
        await state.queue.put(
            QueueItem(kind=kind, thread_id=tid, text=arg, source_msgs=compact_source_msgs)
        )
        self._sync_topic_queue(state)
        if busy_or_queued:
            if kind == "compact":
                await self._send_plain(
                    tid,
                    "🗜 Queued /compact — will run after the current turn finishes.",
                    disable_notification=True,
                )
            elif kind == "new":
                await self._send_plain(
                    tid,
                    "✨ Queued /new — will start a fresh conversation after the current turn finishes.",
                    disable_notification=True,
                )

    async def _on_cmd_status(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            await self._cmd_status(tid)

    async def _on_cmd_context(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            await self._cmd_context(tid)

    async def _on_cmd_files(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            await self._cmd_files(tid, " ".join(context.args).strip())

    async def _on_cmd_usage(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            await self._cmd_usage(tid, " ".join(context.args).strip())

    async def _on_cmd_cost(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            arg = " ".join(context.args).strip()
            reply_msg = self._extract_genuine_reply(update.effective_message)
            if reply_msg is not None and not arg:
                await self._cmd_cost_for_reply(tid, reply_msg)
            else:
                await self._cmd_cost(tid, arg)

    async def _on_cmd_model(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is None:
            return
        topic_label, label_auth = self._extract_topic_label_info(update.effective_message)
        self._ensure_topic_provisioned(
            tid, label=topic_label, overwrite_label=label_auth
        )
        await self._cmd_model(tid, " ".join(context.args).strip())

    async def _on_cmd_restart(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            arg = " ".join(context.args).strip().lower() if context.args else ""
            if arg in ("", "now"):
                await self._cmd_restart(tid)
            elif arg in ("idle", "when-idle", "when_idle", "quiet", "wait"):
                await self._cmd_restart_idle(tid)
            elif arg in ("cancel", "abort", "off"):
                await self._cmd_restart_cancel(tid)
            else:
                await self._send_html(
                    tid,
                    "Usage: <code>/restart</code> (now), <code>/restart idle</code> (when quiet), or <code>/restart cancel</code>.",
                )

    async def _on_cmd_reboot(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            await self._cmd_reboot(tid)

    async def _on_unknown_command(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self._check_auth(update) or not update.message:
            return
        msg = update.message
        text = str(msg.text or "").strip()
        first_tok = text.split(None, 1)[0] if text else ""
        if not first_tok.startswith("/") or first_tok.count("/") > 1:
            await self._on_message(update, context)
            return
        cmd_base, sep, target_bot = first_tok.partition("@")
        if (
            sep
            and self.bot_username
            and target_bot.casefold() != self.bot_username.casefold()
        ):
            return
        tid = self.workspaces.normalize_thread_id(msg.message_thread_id)
        if isinstance(getattr(msg, "message_id", None), int):
            cmd_meta = extract_message_metadata(msg)
            self.store.record_message(
                msg.message_id,
                tid,
                SENDER_USER_COMMAND,
                text,
                kind="text",
                full_text=text,
                sent_at=cmd_meta["sent_at"],
            )
        self._log_action("unknown_command", tid=tid, command=cmd_base)
        cmd_lines = "\n".join(
            f"• <code>/{html.escape(c.command)}</code> — "
            f"{_BOT_COMMAND_HTML_DESCRIPTIONS.get(c.command, html.escape(c.description))}"
            for c in BOT_COMMANDS
        )
        await self._send_html(
            tid,
            f"❓ Unknown command <code>{html.escape(cmd_base)}</code>\n\n"
            f"<b>Available commands:</b>\n{cmd_lines}",
        )

    async def _on_callback_query(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        with self._track_in_flight():
            await self._on_callback_query_impl(update, context)

    async def _on_callback_query_impl(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self._check_auth(update) or not update.callback_query:
            return
        cq = update.callback_query
        data = str(cq.data or "")
        t0 = time.monotonic()

        def _log_cb(
            kind: str,
            outcome: str,
            *,
            tid: int | None = None,
            detail: str | None = None,
            error: str | None = None,
            level: int = logging.INFO,
        ) -> None:
            self._log_action(
                "callback_query",
                tid=tid,
                kind=kind,
                outcome=outcome,
                detail=detail,
                error=error,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                level=level,
            )

        if data.startswith("qr:"):
            parts = data.split(":", 2)
            if len(parts) != 3 or not parts[2].lstrip("-").isdigit():
                await cq.answer("Invalid quota action.")
                _log_cb("qr", "invalid", detail=data)
                return
            action = parts[1]
            tid = self.workspaces.normalize_thread_id(int(parts[2]))
            hold = self.store.get_quota_hold(tid)
            if action in ("schedule", "unschedule", "arm", "disarm"):
                if hold is None:
                    await cq.answer("Quota hold is no longer active.")
                    _log_cb("qr", "no_active_hold", tid=tid, detail=action)
                    return
                schedule = action in ("schedule", "arm")
                self.store.set_quota_hold_auto_resume(tid, schedule)
                if schedule:
                    self._arm_quota_timer(tid, float(hold["reset_at"]))
                else:
                    self._cancel_quota_timer(tid)
                updated_hold = self.store.get_quota_hold(tid) or {
                    **hold,
                    "auto_resume": schedule,
                }
                queued_cnt = len(self.store.list_topic_queues().get(tid, ()))
                if cq.message:
                    await self._refresh_quota_hold_notice(
                        tid,
                        updated_hold,
                        queued_cnt,
                        notice_msg_id=cq.message.message_id,
                        fallback_msg=cq.message,
                        record_edit=True,
                    )
                await cq.answer(
                    "Auto-resume scheduled!"
                    if schedule
                    else "Scheduled auto-resume cancelled."
                )
                _log_cb(
                    "qr",
                    "scheduled" if schedule else "unscheduled",
                    tid=tid,
                    detail=action,
                )
                return

            if action == "now":
                await cq.answer("Use /resume to resume immediately.")
                _log_cb("qr", "hint_resume", tid=tid, detail=action)
                return

            if action == "cancel":
                await cq.answer(
                    "Removed — use /stop all to cancel a hold and clear queued messages."
                )
                _log_cb("qr", "hint_stop_all", tid=tid, detail=action)
                return

            await cq.answer("Unknown quota action.")
            _log_cb("qr", "unknown_action", tid=tid, detail=action)
            return

        if data.startswith("resend:"):
            resolved = self.store.resolve_file_token(data[len("resend:") :])
            if resolved is None:
                await cq.answer("File link expired.")
                _log_cb("resend", "expired")
                return
            tid, rel_path = resolved
            ws = self.workspaces.workspace_for_thread(tid)
            target = (ws / "outbox" / rel_path).resolve()
            outbox_root = (ws / "outbox").resolve()
            if not target.is_file() or outbox_root not in target.parents:
                await cq.answer("File no longer exists.")
                _log_cb("resend", "missing_file", tid=tid, detail=rel_path)
                return
            try:
                await send_artifact_safe(
                    self.app.bot,
                    self.config.allowed_chat_id,
                    tid,
                    target,
                    on_sent=lambda msg, p=target: self._record_sent_message(
                        msg,
                        tid,
                        "bot",
                        f"[file: {p.name}]",
                        kind=infer_artifact_kind(p),
                        filename=p.name,
                    ),
                )
                await cq.answer(f"Sent {target.name}")
                _log_cb("resend", "sent", tid=tid, detail=target.name)
            except Exception as exc:
                err_text = format_exception_text(exc)
                await cq.answer(f"Failed: {err_text}")
                _log_cb(
                    "resend",
                    "error",
                    tid=tid,
                    detail=target.name,
                    error=err_text,
                    level=logging.WARNING,
                )
            return

        if data.startswith(("setmodel:", "setmodel_idx:")):
            parts = data.split(":", 2)
            if len(parts) != 3 or not parts[1].lstrip("-").isdigit():
                await cq.answer("Invalid model selection.")
                _log_cb("setmodel", "invalid", detail=data)
                return
            tid = self.workspaces.normalize_thread_id(int(parts[1]))
            self._ensure_topic_provisioned(tid)
            if parts[0] == "setmodel":
                preset_key = parts[2]
            else:
                keys = list(self.config.model_presets.keys())
                idx = int(parts[2]) if parts[2].isdigit() else -1
                if not (0 <= idx < len(keys)):
                    await cq.answer("Unknown preset.")
                    _log_cb("setmodel", "unknown_index", tid=tid, detail=parts[2])
                    return
                preset_key = keys[idx]
            if preset_key not in self.config.model_presets:
                await cq.answer("Unknown preset.")
                _log_cb("setmodel", "unknown_preset", tid=tid, detail=preset_key)
                return
            spec = self.config.preset_spec(preset_key)
            self.store.set_topic_model(tid, spec)
            await cq.answer(f"Model set: {spec['label']}")
            if cq.message:
                updated_html = f"🧠 Topic model set to <b>{html.escape(spec['label'])}</b>."
                await edit_message_safe(
                    self.app.bot,
                    self.config.allowed_chat_id,
                    cq.message.message_id,
                    updated_html,
                    parse_mode="HTML",
                    reply_markup=self._model_picker_markup(tid),
                )
                preview_txt = _html_to_preview(updated_html)
                self._record_sent_message(
                    cq.message,
                    tid,
                    SENDER_BOT_BRIDGE,
                    preview_txt,
                    kind="text",
                    full_text=preview_txt,
                    edited=True,
                )
            _log_cb("setmodel", "updated", tid=tid, detail=preset_key)
            return

        if data.startswith("aq:"):
            parts = data.split(":")
            if len(parts) != 4 or not parts[2].isdigit() or not parts[3].isdigit():
                await cq.answer("Invalid option.")
                _log_cb("aq", "invalid", detail=data)
                return
            token = parts[1]
            q_idx = int(parts[2])
            opt_idx = int(parts[3])
            pq = self._questions.get(token)
            if pq is None:
                await cq.answer("This question is no longer active.")
                _log_cb("aq", "expired", detail=token)
                return
            if not (0 <= q_idx < len(pq.questions)):
                await cq.answer("Invalid question.")
                _log_cb("aq", "invalid_question", tid=pq.thread_id, detail=str(q_idx))
                return
            q = pq.questions[q_idx]
            if not (0 <= opt_idx < len(q["options"])):
                await cq.answer("Invalid option.")
                _log_cb("aq", "invalid_option", tid=pq.thread_id, detail=str(opt_idx))
                return

            if len(pq.questions) == 1 and not q.get("is_multi_select"):
                pq.selections[0] = [opt_idx]
                await self._complete_question(cq, pq)
                _log_cb("aq", "completed_single", tid=pq.thread_id, detail=f"{q_idx}:{opt_idx}")
                return

            self._questions.toggle_option(pq, q_idx, opt_idx)
            await cq.answer()
            msg_id = pq.message_id or (cq.message.message_id if cq.message else None)
            if msg_id is not None:
                try:
                    await edit_message_safe(
                        self.app.bot,
                        self.config.allowed_chat_id,
                        msg_id,
                        format_question_html(pq),
                        parse_mode="HTML",
                        reply_markup=question_markup(pq),
                    )
                except Exception:
                    pass
            _log_cb("aq", "toggled", tid=pq.thread_id, detail=f"{q_idx}:{opt_idx}")
            return

        if data.startswith("aq_sub:"):
            token = data[len("aq_sub:") :]
            pq = self._questions.get(token)
            if pq is None:
                await cq.answer("This question is no longer active.")
                _log_cb("aq_sub", "expired", detail=token)
                return
            if not all(pq.selections.get(i) for i in range(len(pq.questions))):
                await cq.answer("Please select an option for each question first.")
                _log_cb("aq_sub", "incomplete", tid=pq.thread_id)
                return
            await self._complete_question(cq, pq, toast="Submitted!")
            _log_cb("aq_sub", "submitted", tid=pq.thread_id)
            return

        await cq.answer()
        _log_cb("unknown", "ignored", detail=data)

    # --- Command Implementations ---

    async def _cmd_resume(self, thread_id: int) -> None:
        with self._track_in_flight():
            await self._cmd_resume_impl(thread_id)

    async def _cmd_resume_impl(self, thread_id: int) -> None:
        hold = self.store.get_quota_hold(thread_id)
        if hold is None:
            self._log_action("cmd_resume", tid=thread_id, had_hold=False)
            await self._send_plain(thread_id, "No active quota hold in this topic.")
            return
        self._log_action("cmd_resume", tid=thread_id, had_hold=True)
        await self._release_quota_hold(thread_id, reason="manual")

    async def _cmd_stop(self, thread_id: int, clear_queue: bool = False) -> None:
        with self._track_in_flight():
            await self._cmd_stop_impl(thread_id, clear_queue=clear_queue)

    async def _cmd_stop_impl(self, thread_id: int, clear_queue: bool = False) -> None:
        if clear_queue:
            self._cancel_batch(("text", thread_id))
        hold = self.store.get_quota_hold(thread_id)
        if hold is not None:
            queued_cnt = len(self.store.list_topic_queues().get(thread_id, ()))
            if not clear_queue and queued_cnt > 0:
                if hold.get("auto_resume"):
                    self._cancel_quota_timer(thread_id)
                    self.store.set_quota_hold_auto_resume(thread_id, False)
                    updated_hold = self.store.get_quota_hold(thread_id) or {
                        **hold,
                        "auto_resume": False,
                    }
                    await self._refresh_quota_hold_notice(
                        thread_id, updated_hold, queued_cnt
                    )
                    self._log_action(
                        "cmd_stop",
                        tid=thread_id,
                        clear_queue=clear_queue,
                        outcome="quota_hold_disarmed",
                        cleared=0,
                    )
                    await self._send_plain(
                        thread_id,
                        f"⏸ Cancelled scheduled auto-resume. {queued_cnt} queued message(s) remain held — "
                        "send /resume to run them or /stop all to cancel the hold and discard the queue.",
                    )
                else:
                    self._log_action(
                        "cmd_stop",
                        tid=thread_id,
                        clear_queue=clear_queue,
                        outcome="quota_hold_paused",
                        cleared=0,
                    )
                    await self._send_plain(
                        thread_id,
                        f"ℹ️ Quota hold is paused with {queued_cnt} queued message(s). "
                        "Send /resume to run them or /stop all to cancel the hold and discard the queue.",
                    )
                return

            self._cancel_quota_timer(thread_id)
            self.store.clear_quota_hold(thread_id)
            cleared_q = queued_cnt if clear_queue else 0
            if clear_queue:
                self.store.set_topic_queue(thread_id, [])
            now_hhmm = datetime.now().strftime("%H:%M")
            if clear_queue and cleared_q:
                resolved_note = (
                    f"🛑 <b>Hold cancelled via /stop all at <code>{html.escape(now_hhmm)}</code></b> "
                    f"(discarded {cleared_q} queued message(s))."
                )
            elif clear_queue:
                resolved_note = (
                    f"🛑 <b>Hold cancelled via /stop all at <code>{html.escape(now_hhmm)}</code>.</b>"
                )
            else:
                resolved_note = (
                    f"🛑 <b>Hold cancelled via /stop at <code>{html.escape(now_hhmm)}</code>.</b>"
                )
            await self._finalize_quota_hold_notice(hold, resolved_note)
            state = self.topics.get(thread_id)
            if state is None or (state.active_run is None and not state.turn_busy):
                self._log_action(
                    "cmd_stop",
                    tid=thread_id,
                    clear_queue=clear_queue,
                    outcome="quota_hold_cancelled",
                    cleared=cleared_q,
                )
                extra = f" (cleared {cleared_q} queued item(s))" if cleared_q else ""
                await self._send_plain(thread_id, f"🛑 Cancelled quota hold{extra}.")
                if clear_queue:
                    self._maybe_schedule_idle_restart()
                return

        state = self.topics.get(thread_id)
        if state is None:
            self._log_action(
                "cmd_stop",
                tid=thread_id,
                clear_queue=clear_queue,
                outcome="idle",
                cleared=0,
            )
            await self._send_plain(thread_id, "Nothing is running in this topic.")
            return
        cleared = 0
        if clear_queue:
            state.carried_prompts.clear()
            state.carried_steered = None
            cleared = state.queue.clear()
            self._sync_topic_queue(state)
        if state.active_run is not None:
            state.steered = False
            self.store.clear_active_turn(thread_id)
            state.active_run.cancel()
            self._log_action(
                "cmd_stop",
                tid=thread_id,
                clear_queue=clear_queue,
                outcome="cancelled_active",
                cleared=cleared,
            )
            extra = f" (cleared {cleared} queued item(s))" if cleared else ""
            await self._send_plain(
                thread_id, f"🛑 Sent interrupt to active run{extra}."
            )
        elif state.turn_busy:
            state.steered = False
            state.pending_cancel = True
            self.store.clear_active_turn(thread_id)
            self._log_action(
                "cmd_stop",
                tid=thread_id,
                clear_queue=clear_queue,
                outcome="pending_cancel",
                cleared=cleared,
            )
            extra = f" (cleared {cleared} queued item(s))" if cleared else ""
            await self._send_plain(
                thread_id, f"🛑 Stopping active run{extra}."
            )
        else:
            self._log_action(
                "cmd_stop",
                tid=thread_id,
                clear_queue=clear_queue,
                outcome="idle",
                cleared=cleared,
            )
            msg = f"Cleared {cleared} queued item(s)." if cleared else "Nothing is running in this topic."
            await self._send_plain(thread_id, msg)
            if cleared:
                self._maybe_schedule_idle_restart()

    def _format_update_check_summary(self) -> str:
        interval = getattr(self.config, "agy_update_check_interval", 0.0)
        if interval <= 0:
            return "disabled"
        every = format_duration_str(interval)
        if self.runner.last_update_at is not None and self.runner.last_update_result is not None:
            ago = format_duration_str(max(0.0, time.monotonic() - self.runner.last_update_at))
            res = self.runner.last_update_result
            if res.updated:
                if res.before_version and res.after_version and res.before_version != res.after_version:
                    outcome = f"updated {res.before_version} → {res.after_version}"
                else:
                    outcome = "updated"
            elif res.ok:
                outcome = "up to date"
            else:
                outcome = "failed"
            return f"every {every} (last {ago} ago: {outcome})"
        if self._next_update_check_at is not None:
            rem = format_duration_str(max(0.0, self._next_update_check_at - time.monotonic()))
            return f"every {every} (next in {rem})"
        return f"every {every}"

    async def _cmd_status(self, thread_id: int) -> None:
        t0 = time.monotonic()
        ws = self._ensure_topic_provisioned(thread_id)
        topic_row = self.store.get_topic(thread_id) or {}
        state = self.topics.get(thread_id)
        label = resolve_topic_label(thread_id, topic_row.get("label"))
        model_spec = topic_row.get("model_spec")
        model_label = (
            str(model_spec.get("label"))
            if isinstance(model_spec, dict) and model_spec.get("label")
            else str(self.config.preset_spec(self.config.default_preset)["label"])
        )
        busy_seconds: int | None = None
        if state and state.turn_busy:
            busy_seconds = (
                int(time.monotonic() - state.active_started_at)
                if state.active_started_at
                else 0
            )
        vm = psutil.virtual_memory()
        try:
            load1, load5, load15 = os.getloadavg()
            load_str = f"{load1:.2f}, {load5:.2f}, {load15:.2f}"
        except OSError:
            load_str = "n/a"

        queue_depth = state.queue.qsize() if state else 0
        disks = collect_disk_usage(fallback_paths=(ws, self.config.workspaces_dir))
        agy_cli_version = await self.runner.get_cached_agy_version(timeout=5.0)
        acp_status = self.runner.get_acp_status()
        bridge_uptime = format_duration_str(max(0.0, time.monotonic() - self._started_at))

        quota_hold_summary: str | None = None
        hold = self.store.get_quota_hold(thread_id)
        if hold is not None:
            if hold.get("auto_resume"):
                rem = format_duration_str(max(0.0, float(hold["reset_at"]) - time.time()))
                quota_hold_summary = f"paused (auto-resume in {rem})"
            else:
                quota_hold_summary = "paused (manual /resume)"

        conv_id = topic_row.get("conversation_id")
        context_status = None
        if conv_id:
            live_ctx = self.runner.get_session_context(conv_id)
            tail_ctx = await asyncio.to_thread(
                read_latest_transcript_context,
                self.runner.brain_dir,
                conv_id,
            )
            context_status = resolve_context_status(
                live_context=live_ctx,
                cached_used=topic_row.get("context_used"),
                cached_size=topic_row.get("context_size"),
                cached_updated_at=topic_row.get("context_updated_at"),
                tail_context=tail_ctx,
                model_spec=model_spec,
                turn_busy=bool(state and state.turn_busy),
            )
        session_cost = (
            self.store.summarize_costs(thread_id=thread_id, conversation_id=conv_id)
            if conv_id
            else None
        )
        last_turn = self.store.get_latest_turn_cost(thread_id=thread_id)
        spend_parts: list[str] = []
        if session_cost and int(session_cost.get("turns") or 0) > 0:
            s_turns = int(session_cost["turns"])
            t_word = "turn" if s_turns == 1 else "turns"
            spend_parts.append(
                f"session {format_usd(float(session_cost['total_usd']), estimated=bool(session_cost['any_estimated']))} ({s_turns} {t_word})"
            )
        if last_turn is not None and last_turn.get("total_usd") is not None:
            spend_parts.append(
                f"last {format_usd(float(last_turn['total_usd']), estimated=bool(last_turn.get('estimated')))}"
            )
        spend_summary = " · ".join(spend_parts) if spend_parts else None

        text = format_status_html(
            label=label,
            uptime=read_uptime_str(),
            cpu_pct=psutil.cpu_percent(interval=None),
            load_str=load_str,
            mem_used_gib=vm.used / (1024**3),
            mem_total_gib=vm.total / (1024**3),
            mem_pct=vm.percent,
            disks=disks,
            bridge_uptime=bridge_uptime,
            bridge_pid=os.getpid(),
            bridge_rev=self._bridge_rev,
            agy_cli_version=agy_cli_version,
            acp_status=acp_status,
            update_check_summary=self._format_update_check_summary(),
            pending_restart_summary=self._format_pending_restart_summary(),
            quota_hold_summary=quota_hold_summary,
            busy_seconds=busy_seconds,
            queue_depth=queue_depth,
            active_topics=sum(1 for s in self.topics.values() if s.turn_busy),
            model_label=model_label,
            workspace=ws,
            conv_id=conv_id,
            context_status=context_status,
            spend_summary=spend_summary,
        )
        await self._send_html(thread_id, text)
        self._log_action(
            "cmd_status",
            tid=thread_id,
            queue_depth=queue_depth,
            busy_seconds=busy_seconds,
            agy_cli_version=agy_cli_version,
            acp_running=acp_status.running,
            acp_version=acp_status.version,
            elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
        )

    async def _cmd_context(self, thread_id: int) -> None:
        t0 = time.monotonic()
        ws = self._ensure_topic_provisioned(thread_id)
        topic_row = self.store.get_topic(thread_id) or {}
        state = self.topics.get(thread_id)
        label = resolve_topic_label(thread_id, topic_row.get("label"))
        model_spec = topic_row.get("model_spec")
        model_label = (
            str(model_spec.get("label"))
            if isinstance(model_spec, dict) and model_spec.get("label")
            else str(self.config.preset_spec(self.config.default_preset)["label"])
        )
        conv_id = topic_row.get("conversation_id")
        live_ctx = self.runner.get_session_context(conv_id) if conv_id else None
        breakdown = await asyncio.to_thread(
            inspect_conversation_context,
            brain_dir=self.runner.brain_dir,
            conversation_id=conv_id,
            workspace_dir=ws,
            model_spec=model_spec,
            live_context=live_ctx,
            cached_used=topic_row.get("context_used"),
            cached_size=topic_row.get("context_size"),
            cached_updated_at=topic_row.get("context_updated_at"),
            turn_busy=bool(state and state.turn_busy),
            settings_path=self.runner.settings_path,
        )
        session_cost = (
            self.store.summarize_costs(thread_id=thread_id, conversation_id=conv_id)
            if conv_id
            else None
        )
        raw_session_tokens = (
            session_cost.get("total_tokens")
            if isinstance(session_cost, dict)
            else None
        )
        session_billed_tokens = (
            int(raw_session_tokens)
            if raw_session_tokens is not None and int(raw_session_tokens) > 0
            else None
        )
        text = format_context_html(
            breakdown,
            label=label,
            model_label=model_label,
            session_billed_tokens=session_billed_tokens,
        )
        await self._send_html(thread_id, text)
        self._log_action(
            "cmd_context",
            tid=thread_id,
            sid=conv_id,
            used=breakdown.used,
            size=breakdown.size,
            just_compacted=breakdown.just_compacted,
            checkpoints=breakdown.checkpoint_count,
            elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
        )

    async def _cmd_files(self, thread_id: int, arg: str) -> None:
        with self._track_in_flight():
            await self._cmd_files_impl(thread_id, arg)

    async def _cmd_files_impl(self, thread_id: int, arg: str) -> None:
        t0 = time.monotonic()
        ws = self._ensure_topic_provisioned(thread_id)
        items = self.workspaces.list_recent_outbox(ws, limit=20)
        if not items:
            self._log_action(
                "cmd_files",
                tid=thread_id,
                action="empty",
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            await self._send_plain(thread_id, "outbox/ is currently empty for this topic.")
            return
        if arg:
            selected_rel: str | None = None
            if arg.isdigit() and 0 <= (idx := int(arg) - 1) < len(items):
                selected_rel = items[idx][0]
            else:
                for rel, _, _ in items:
                    if rel == arg or Path(rel).name == arg:
                        selected_rel = rel
                        break
            if selected_rel is None:
                self._log_action(
                    "cmd_files",
                    tid=thread_id,
                    arg=arg,
                    action="invalid",
                    elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                )
                await self._send_plain(
                    thread_id,
                    f"No outbox file matching {arg!r}. Run /files to list available files.",
                )
                return
            selected_path = (ws / "outbox" / selected_rel).resolve()
            try:
                await send_artifact_safe(
                    self.app.bot,
                    self.config.allowed_chat_id,
                    thread_id,
                    selected_path,
                    on_sent=lambda msg, p=selected_path: self._record_sent_message(
                        msg,
                        thread_id,
                        "bot",
                        f"[file: {p.name}]",
                        kind=infer_artifact_kind(p),
                        filename=p.name,
                    ),
                )
                self._log_action(
                    "cmd_files",
                    tid=thread_id,
                    arg=arg,
                    action="send",
                    file=selected_rel,
                    ok=True,
                    elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                )
            except Exception as exc:
                err_text = format_exception_text(exc)
                self._log_action(
                    "cmd_files",
                    tid=thread_id,
                    arg=arg,
                    action="send",
                    file=selected_rel,
                    ok=False,
                    error=err_text,
                    elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                    level=logging.WARNING,
                )
                await self._send_html(
                    thread_id,
                    f"⚠️ Failed to send <code>{html.escape(selected_rel)}</code>: "
                    f"{html.escape(err_text)}",
                )
            return

        lines = ["<b>Recent files in outbox/:</b>"]
        keyboard_rows: list[list[InlineKeyboardButton]] = []
        for idx, (rel, size, _) in enumerate(items, start=1):
            lines.append(f"{idx}. <code>{html.escape(rel)}</code> ({format_size(size)})")
            if idx <= 8:
                tok = self.store.register_file_token(thread_id, rel)
                short_name = Path(rel).name
                if len(short_name) > 22:
                    short_name = short_name[:19] + "..."
                btn = InlineKeyboardButton(f"📎 {idx}. {short_name}", callback_data=f"resend:{tok}")
                if idx % 2 == 1:
                    keyboard_rows.append([btn])
                else:
                    keyboard_rows[-1].append(btn)
        lines.append("\nTap a button or send <code>/files &lt;number|name&gt;</code> to re-send.")
        await self._send_html(
            thread_id,
            "\n".join(lines),
            reply_markup=InlineKeyboardMarkup(keyboard_rows) if keyboard_rows else None,
        )
        self._log_action(
            "cmd_files",
            tid=thread_id,
            action="list",
            count=len(items),
            elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
        )

    async def _send_status_placeholder(
        self, thread_id: int, text: str
    ) -> int | None:
        if remaining_retry_wait(self.config.allowed_chat_id) > 0:
            return None
        try:
            sent = await send_message_safe(
                self.app.bot,
                self.config.allowed_chat_id,
                thread_id,
                text,
                parse_mode=None,
                retry_on_flood=False,
            )
            mid = getattr(sent, "message_id", None)
            if isinstance(mid, int):
                self.store.note_message_id(thread_id, mid)
                return mid
        except Exception as exc:
            LOGGER.debug("Failed sending status placeholder: %s", exc)
        return None

    async def _deliver_or_edit(
        self,
        thread_id: int,
        status_msg_id: int | None,
        final_text: str,
        *,
        parse_mode: str | None,
    ) -> None:
        if status_msg_id is not None:
            try:
                edited = await edit_message_safe(
                    self.app.bot,
                    self.config.allowed_chat_id,
                    status_msg_id,
                    final_text,
                    parse_mode=parse_mode,
                )
                if edited is not None:
                    preview = (
                        _html_to_preview(final_text)
                        if parse_mode == "HTML"
                        else final_text
                    )
                    edit_meta = extract_message_metadata(edited)
                    self.store.record_message(
                        status_msg_id,
                        thread_id,
                        SENDER_BOT_BRIDGE,
                        preview,
                        kind="text",
                        full_text=preview,
                        sent_at=edit_meta["sent_at"],
                        edited=True,
                        edited_at=edit_meta["edited_at"],
                    )
                    return
            except Exception as edit_exc:
                LOGGER.debug(
                    "Failed editing status message %s: %s",
                    status_msg_id,
                    edit_exc,
                )
        if parse_mode == "HTML":
            await self._send_html(thread_id, final_text)
        else:
            await self._send_plain(thread_id, final_text)

    async def _resolve_weekly_quota_cycle(
        self, thread_id: int, ws: Path, *, now_ts: float
    ) -> tuple[WeeklyQuotaCycle | None, str | None, int | None, bool]:
        """Resolve current 7-day quota cycle from cache or live `/usage`."""
        cached = self.store.get_weekly_quota_reset()
        primary_cf = self.config.primary_group_name.strip().casefold()
        cached_matches = (
            cached is not None and str(cached["group"]).strip().casefold() == primary_cf
        )
        if cached_matches and cached is not None and float(cached["reset_ts"]) > now_ts:
            return (
                build_weekly_quota_cycle(
                    str(cached["group"]),
                    float(cached["reset_ts"]),
                    str(cached["reset_iso"]),
                ),
                None,
                None,
                True,
            )

        usage_task: asyncio.Task[Any] = asyncio.create_task(
            self.runner.get_usage(cwd=ws)
        )
        status_msg_id = await self._send_status_placeholder(
            thread_id, "⏳ Checking quota cycle..."
        )
        try:
            usage = await usage_task
        except Exception as exc:
            if cached_matches and cached is not None:
                return (
                    project_weekly_quota_cycle(
                        str(cached["group"]),
                        float(cached["reset_ts"]),
                        now_ts=now_ts,
                        stale_fallback=True,
                    ),
                    None,
                    status_msg_id,
                    False,
                )
            return (
                None,
                f"Failed to query agy /usage for weekly reset: {format_exception_text(exc)}",
                status_msg_id,
                False,
            )
        except BaseException:
            if not usage_task.done():
                usage_task.cancel()
            elif not usage_task.cancelled():
                usage_task.exception()
            raise

        cycle = self._record_weekly_reset_from_usage(usage, now_ts=now_ts)
        if cycle is not None:
            return cycle, None, status_msg_id, False
        if cached_matches and cached is not None:
            return (
                project_weekly_quota_cycle(
                    str(cached["group"]),
                    float(cached["reset_ts"]),
                    now_ts=now_ts,
                    stale_fallback=False,
                ),
                None,
                status_msg_id,
                False,
            )

        primary_disabled = False
        for grp in usage.get("groups") or []:
            if (
                isinstance(grp, dict)
                and str(grp.get("name") or "").strip().casefold() == primary_cf
            ):
                primary_disabled = bool(grp.get("weekly_disabled"))
                break
        if primary_disabled:
            return (
                None,
                f"{self.config.primary_group_name} weekly quota bucket is disabled.",
                status_msg_id,
                False,
            )
        return (
            None,
            f"No active 7-day reset timestamp returned by /usage yet ({self.config.primary_group_name} weekly quota may be at 100% unused).",
            status_msg_id,
            False,
        )

    async def _cmd_usage(self, thread_id: int, arg: str = "") -> None:
        t0 = time.monotonic()
        mode = arg.strip().lower()
        if mode not in ("", "raw"):
            self._log_action(
                "cmd_usage",
                tid=thread_id,
                mode="invalid",
                arg=arg,
                ok=False,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            await self._send_html(
                thread_id, "Usage: <code>/usage</code> or <code>/usage raw</code>"
            )
            return
        is_raw = mode == "raw"
        mode_lbl = "raw" if is_raw else "parsed"
        ws = self._ensure_topic_provisioned(thread_id)
        usage_task: asyncio.Task[Any] = asyncio.create_task(
            self.runner.get_usage_raw(cwd=ws)
            if is_raw
            else self.runner.get_usage(cwd=ws)
        )
        status_msg_id: int | None = None
        try:
            status_msg_id = await self._send_status_placeholder(
                thread_id, "⏳ Checking usage..."
            )
            usage = await usage_task
        except Exception as exc:
            err_text = format_exception_text(exc)
            self._log_action(
                "cmd_usage",
                tid=thread_id,
                mode=mode_lbl,
                ok=False,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                error=err_text,
                level=logging.WARNING,
            )
            await self._deliver_or_edit(
                thread_id,
                status_msg_id,
                f"⚠️ Failed to query agy /usage: {err_text}",
                parse_mode=None,
            )
            return
        except BaseException:
            if not usage_task.done():
                usage_task.cancel()
            elif not usage_task.cancelled():
                usage_task.exception()
            raise

        if is_raw:
            raw_str = str(usage)
            is_json = False
            try:
                display_raw = json.dumps(json.loads(raw_str), indent=2, ensure_ascii=False)
                is_json = True
            except (ValueError, TypeError):
                display_raw = raw_str
            chunks = split_text(display_raw, max_len=3100) or ["(empty)"]

            def _wrap_raw(chunk: str) -> str:
                esc = html.escape(chunk)
                return (
                    f'<pre><code class="language-json">{esc}</code></pre>'
                    if is_json
                    else f"<pre>{esc}</pre>"
                )

            await self._deliver_or_edit(
                thread_id, status_msg_id, _wrap_raw(chunks[0]), parse_mode="HTML"
            )
            for extra in chunks[1:]:
                await self._send_html(thread_id, _wrap_raw(extra))
            self._log_action(
                "cmd_usage",
                tid=thread_id,
                mode=mode_lbl,
                ok=True,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            return

        now_ts = time.time()
        cycle = self._record_weekly_reset_from_usage(usage, now_ts=now_ts)
        if cycle is None:
            cached = self.store.get_weekly_quota_reset()
            primary_cf = self.config.primary_group_name.strip().casefold()
            if cached is not None and str(cached["group"]).strip().casefold() == primary_cf:
                r_ts = float(cached["reset_ts"])
                if r_ts > now_ts:
                    cycle = build_weekly_quota_cycle(
                        str(cached["group"]), r_ts, str(cached["reset_iso"])
                    )
                else:
                    cycle = project_weekly_quota_cycle(
                        str(cached["group"]), r_ts, now_ts=now_ts, stale_fallback=False
                    )

        c24 = self.store.summarize_costs(since_ts=now_ts - 86400)
        if cycle is not None:
            c_cycle = self.store.summarize_costs(since_ts=cycle.start_ts)
            spend_footer = (
                f"<b>Bridge spend:</b> 24h {format_usd(c24['total_usd'], estimated=bool(c24['any_estimated']))} · "
                f"cycle {format_usd(c_cycle['total_usd'], estimated=bool(c_cycle['any_estimated']))} (<code>/cost</code> for details)"
                if int(c_cycle.get("turns") or 0) > 0 or int(c24.get("turns") or 0) > 0
                else None
            )
        else:
            c7 = self.store.summarize_costs(since_ts=now_ts - 7 * 86400)
            spend_footer = (
                f"<b>Bridge spend:</b> 24h {format_usd(c24['total_usd'], estimated=bool(c24['any_estimated']))} · "
                f"7d {format_usd(c7['total_usd'], estimated=bool(c7['any_estimated']))} (<code>/cost</code> for details)"
                if int(c7.get("turns") or 0) > 0
                else None
            )
        text = format_usage_html(
            usage,
            self.config.low_quota_threshold_percent,
            spend_footer=spend_footer,
        )
        await self._deliver_or_edit(thread_id, status_msg_id, text, parse_mode="HTML")
        self._log_action(
            "cmd_usage",
            tid=thread_id,
            mode=mode_lbl,
            ok=True,
            elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
        )

    async def _cmd_cost(self, thread_id: int, arg: str = "") -> None:
        t0 = time.monotonic()
        ws = self._ensure_topic_provisioned(thread_id)
        topic_row = self.store.get_topic(thread_id) or {}
        label = resolve_topic_label(thread_id, topic_row.get("label"))
        mode = arg.strip().lower()
        now_ts = time.time()
        subtitle: str | None = None
        status_msg_id: int | None = None
        extra_log: dict[str, Any] = {}
        if mode in ("", "cycle", "quota", "reset", "week"):
            cycle, cycle_err, status_msg_id, cache_hit = (
                await self._resolve_weekly_quota_cycle(thread_id, ws, now_ts=now_ts)
            )
            if cycle is None:
                err_html = (
                    f"⚠️ {html.escape(cycle_err or 'Unable to determine current 7-day quota cycle.')}"
                    "\n\n<i>Try <code>/cost 7d</code> or <code>/cost 24h</code> instead.</i>"
                )
                await self._deliver_or_edit(
                    thread_id, status_msg_id, err_html, parse_mode="HTML"
                )
                self._log_action(
                    "cmd_cost",
                    tid=thread_id,
                    mode="cycle",
                    ok=False,
                    error=cycle_err,
                    elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                    level=logging.WARNING,
                )
                return
            title = "Current 7d Cycle"
            subtitle = format_weekly_cycle_subtitle(cycle)
            since_ts: float | None = cycle.start_ts
            filter_tid: int | None = None
            show_by_topic = True
            mode_lbl = "cycle"
            extra_log = {
                "cache_hit": cache_hit,
                "projected": cycle.projected,
                "stale_fallback": cycle.stale_fallback,
            }
        elif mode in ("24h", "1d"):
            title = "Past 24h"
            since_ts = now_ts - 86400
            filter_tid = None
            show_by_topic = True
            mode_lbl = "24h"
        elif mode == "7d":
            title = "Past 7d"
            since_ts = now_ts - 7 * 86400
            filter_tid = None
            show_by_topic = True
            mode_lbl = "7d"
        elif mode == "30d":
            title = "Past 30d"
            since_ts = now_ts - 30 * 86400
            filter_tid = None
            show_by_topic = True
            mode_lbl = "30d"
        elif mode == "all":
            title = "All Time"
            since_ts = None
            filter_tid = None
            show_by_topic = True
            mode_lbl = "all"
        elif mode == "topic":
            title = f"Topic: {label}"
            since_ts = None
            filter_tid = thread_id
            show_by_topic = False
            mode_lbl = "topic"
        else:
            self._log_action(
                "cmd_cost",
                tid=thread_id,
                mode="invalid",
                arg=arg,
                ok=False,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            await self._send_html(
                thread_id, "Usage: <code>/cost [cycle|24h|7d|30d|topic|all]</code>"
            )
            return

        conv_id = topic_row.get("conversation_id")
        summary = self.store.summarize_costs(since_ts=since_ts, thread_id=filter_tid)
        session_summary = (
            self.store.summarize_costs(thread_id=thread_id, conversation_id=conv_id)
            if conv_id
            else None
        )
        last_turn = self.store.get_latest_turn_cost(thread_id=thread_id)
        text = format_cost_html(
            title=title,
            subtitle=subtitle,
            summary=summary,
            topic_label=label,
            session_summary=session_summary,
            last_turn=last_turn,
            show_by_topic=show_by_topic,
        )
        await self._deliver_or_edit(thread_id, status_msg_id, text, parse_mode="HTML")
        self._log_action(
            "cmd_cost",
            tid=thread_id,
            mode=mode_lbl,
            turns=summary.get("turns"),
            total_usd=summary.get("total_usd"),
            ok=True,
            elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            **extra_log,
        )

    async def _cmd_cost_for_reply(self, thread_id: int, reply_msg: Any) -> None:
        t0 = time.monotonic()
        reply_mid = getattr(reply_msg, "message_id", None)
        if not isinstance(reply_mid, int) or isinstance(reply_mid, bool):
            await self._cmd_cost(thread_id, "")
            return
        self._ensure_topic_provisioned(thread_id)
        meta = extract_message_metadata(reply_msg)
        from_user = getattr(reply_msg, "from_user", None)
        fallback_sender = (
            ("bot" if getattr(from_user, "is_bot", False) else "user")
            if from_user is not None
            else None
        )
        fallback_preview = (extract_message_text(reply_msg) or "").strip()[:200]
        resolved = self.store.resolve_turn_cost_for_message(
            thread_id,
            reply_mid,
            fallback_sent_at=meta.get("sent_at"),
            fallback_sender=fallback_sender,
            fallback_preview=fallback_preview,
        )
        status = str(resolved.get("status") or "unmatched")
        turn = resolved.get("turn")
        msg_ref = resolved.get("message")
        earliest_turn_at = resolved.get("earliest_turn_at")

        if status in ("exact", "timestamp") and isinstance(turn, dict):
            turn_tid = int(turn["thread_id"])
            topic_row = self.store.get_topic(turn_tid) or {}
            label = resolve_topic_label(turn_tid, topic_row.get("label"))
            text = format_turn_cost_html(
                turn=turn,
                topic_label=label,
                message_ref=msg_ref,
                match_source=status,
            )
            await self._send_html(thread_id, text)
            self._log_action(
                "cmd_cost",
                tid=thread_id,
                mode="reply",
                match=status,
                reply_msg_id=reply_mid,
                turn_id=turn.get("id"),
                total_usd=turn.get("total_usd"),
                ok=True,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            return

        if status == "not_a_turn":
            await self._send_html(
                thread_id,
                f"ℹ️ Message <code>#{reply_mid}</code> is a bridge command or notice, not part of an agent turn.",
            )
            self._log_action(
                "cmd_cost",
                tid=thread_id,
                mode="reply",
                match="not_a_turn",
                reply_msg_id=reply_mid,
                ok=True,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            return

        target_tid = int((msg_ref or {}).get("thread_id") or thread_id)
        msg_ts = (msg_ref or {}).get("created_at")
        state = self.topics.get(target_tid)
        match_lbl = "unmatched"
        if state is not None and state.turn_busy:
            latest = self.store.get_latest_turn_cost(thread_id=target_tid)
            latest_fin = float(latest["finished_at"]) if latest is not None else None
            in_active = (
                reply_mid in state.active_source_msg_ids
                or reply_mid in state.ipc_msg_ids_this_turn
                or (
                    state.active_wall_started_at is not None
                    and msg_ts is not None
                    and float(msg_ts) >= state.active_wall_started_at - 90.0
                    and (latest_fin is None or float(msg_ts) > latest_fin)
                )
            )
            if in_active:
                match_lbl = "in_progress"
        if match_lbl == "unmatched" and state is not None:
            queued_items = (*state.carried_prompts, *state.queue._items)
            if any(
                isinstance(m, dict) and m.get("msg_id") == reply_mid
                for it in queued_items
                for m in it.source_msgs
            ):
                match_lbl = "queued"

        if match_lbl == "in_progress":
            await self._send_html(
                thread_id,
                "⏳ That turn is still in progress — reply <code>/cost</code> again once it finishes.",
            )
        elif match_lbl == "queued":
            await self._send_html(
                thread_id,
                "⏳ That message is queued and hasn't run yet.",
            )
        else:
            extra = ""
            if (
                earliest_turn_at is not None
                and msg_ts is not None
                and float(msg_ts) < float(earliest_turn_at) - 90.0
            ):
                started_lbl = (
                    datetime.fromtimestamp(float(earliest_turn_at))
                    .astimezone()
                    .strftime("%b %d %H:%M")
                )
                extra = f" (cost tracking started {html.escape(started_lbl)})"
            await self._send_html(
                thread_id,
                f"ℹ️ No tracked turn cost found for message <code>#{reply_mid}</code>{extra}.",
            )
        self._log_action(
            "cmd_cost",
            tid=thread_id,
            mode="reply",
            match=match_lbl,
            reply_msg_id=reply_mid,
            ok=True,
            elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
        )

    async def _cmd_model(self, thread_id: int, arg: str) -> None:
        t0 = time.monotonic()
        if not arg:
            current = await self._ensure_topic_model(thread_id, announce_fallback=False)
            text = (
                f"<b>Topic Model:</b> {html.escape(current['label'])}\n\n"
                "Choose a preset below, or run:\n"
                "• <code>/model auto</code> — re-pick using quota rule\n"
                "• <code>/model list</code> — list all agy models\n"
                "• <code>/model &lt;planner&gt; + &lt;executor&gt;</code> — custom Orchestrator pair\n"
                "• <code>/model &lt;slug-or-label&gt;</code> — single model"
            )
            await self._send_html(
                thread_id, text, reply_markup=self._model_picker_markup(thread_id)
            )
            self._log_action(
                "cmd_model",
                tid=thread_id,
                action="picker",
                model=current.get("preset") or current.get("model"),
                ok=True,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            return

        low = arg.strip().lower()
        if low == "auto":
            spec, reason = await self._select_default_model()
            self.store.set_topic_model(thread_id, spec)
            msg = f"🧠 Topic model set to <b>{html.escape(spec['label'])}</b>."
            if reason:
                msg += f"\n<i>({html.escape(reason)})</i>"
            await self._send_html(thread_id, msg)
            self._log_action(
                "cmd_model",
                tid=thread_id,
                arg=arg,
                action="auto",
                model=spec.get("preset") or spec.get("model"),
                ok=True,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            return

        if low == "list":
            try:
                models = await self.runner.list_models()
            except Exception as exc:
                err_text = format_exception_text(exc)
                self._log_action(
                    "cmd_model",
                    tid=thread_id,
                    arg=arg,
                    action="list",
                    ok=False,
                    error=err_text,
                    elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                    level=logging.WARNING,
                )
                await self._send_plain(
                    thread_id, f"⚠️ Failed to run agy models: {err_text}"
                )
                return
            lines = ["<b>Available agy models:</b>"] + [
                f"• <code>{html.escape(slug)}</code> — {html.escape(label)}"
                for slug, label in models
            ]
            await self._send_html(thread_id, "\n".join(lines))
            self._log_action(
                "cmd_model",
                tid=thread_id,
                arg=arg,
                action="list",
                count=len(models),
                ok=True,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
            )
            return

        for key, preset in self.config.model_presets.items():
            label = str(preset.get("label") or key)
            if low in (key.casefold(), label.casefold()):
                spec = self.config.preset_spec(key)
                self.store.set_topic_model(thread_id, spec)
                await self._send_html(
                    thread_id,
                    f"🧠 Topic model set to <b>{html.escape(spec['label'])}</b>.",
                )
                self._log_action(
                    "cmd_model",
                    tid=thread_id,
                    arg=arg,
                    action="preset",
                    model=spec.get("preset") or spec.get("model"),
                    ok=True,
                    elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                )
                return

        try:
            models = await self.runner.list_models()
        except Exception as exc:
            err_text = format_exception_text(exc)
            self._log_action(
                "cmd_model",
                tid=thread_id,
                arg=arg,
                action="custom",
                ok=False,
                error=err_text,
                elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                level=logging.WARNING,
            )
            await self._send_plain(
                thread_id, f"⚠️ Failed to query agy models: {err_text}"
            )
            return

        if "+" in arg:
            left_q, right_q = [part.strip() for part in arg.split("+", 1)]
            planner = resolve_model_label(left_q, models)
            executor = resolve_model_label(right_q, models)
            if not planner or not executor:
                self._log_action(
                    "cmd_model",
                    tid=thread_id,
                    arg=arg,
                    action="custom_invalid",
                    ok=False,
                    elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                )
                await self._send_plain(
                    thread_id,
                    f"Could not uniquely resolve pair {arg!r}. Use /model list to check exact model names or slugs.",
                )
                return
            spec = {
                "preset": "custom-orchestrator",
                "label": f"Orchestrator: {planner[1]} + {executor[1]}",
                "model": "gemini-pro-orchestrator-neon",
                "orchestrator": {"planner": planner[1], "executor": executor[1]},
            }
        else:
            single = resolve_model_label(arg, models)
            if not single:
                self._log_action(
                    "cmd_model",
                    tid=thread_id,
                    arg=arg,
                    action="single_invalid",
                    ok=False,
                    elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
                )
                await self._send_plain(thread_id, f"Unknown model {arg!r}. Use /model or /model list.")
                return
            spec = {"preset": single[0], "label": single[1], "model": single[0]}

        self.store.set_topic_model(thread_id, spec)
        await self._send_html(
            thread_id,
            f"🧠 Topic model set to <b>{html.escape(spec['label'])}</b>.",
        )
        self._log_action(
            "cmd_model",
            tid=thread_id,
            arg=arg,
            action="custom",
            model=spec.get("label"),
            ok=True,
            elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
        )

    async def _commit_offset_and_notice(
        self,
        thread_id: int,
        kind: str,
        *,
        notify_thread_ids: Sequence[int] | None = None,
        extra: dict[str, Any] | None = None,
    ) -> None:
        if notify_thread_ids is None:
            tids = [self.workspaces.normalize_thread_id(thread_id)]
        else:
            tids = []
            for raw_tid in notify_thread_ids:
                norm = self.workspaces.normalize_thread_id(raw_tid)
                if norm not in tids:
                    tids.append(norm)
        payload: dict[str, Any] = {
            "thread_id": (tids[0] if tids else None),
            "thread_ids": tids,
            "kind": kind,
        }
        if extra:
            payload.update(extra)
        self.store.set_meta("pending_startup_notice", json.dumps(payload))
        if self.app.updater is not None and self.app.updater.running:
            try:
                await self.app.updater.stop()
            except Exception as exc:
                LOGGER.warning("Failed stopping updater before %s: %s", kind, exc)
        if self._last_update_id is not None:
            self.store.set_meta("last_update_id", str(self._last_update_id))
            try:
                await self.app.bot.get_updates(offset=self._last_update_id + 1, timeout=0)
            except Exception as exc:
                LOGGER.warning("Failed to ack Telegram offset before %s: %s", kind, exc)

    async def _run_restart_update_check(self, *, reason: str) -> dict[str, Any]:
        try:
            upd = await self.runner.update_agy(
                timeout=45.0, reason=reason, recycle_acp=False
            )
            return {
                "agy_updated": upd.updated,
                "agy_before": upd.before_version,
                "agy_after": upd.after_version,
                "agy_update_error": None if upd.ok else upd.error,
            }
        except Exception as exc:
            err_txt = format_exception_text(exc)
            LOGGER.warning("agy update check during %s failed: %s", reason, err_txt)
            return {
                "agy_updated": False,
                "agy_before": None,
                "agy_after": None,
                "agy_update_error": err_txt,
            }

    async def _execute_systemctl_restart(
        self,
        *,
        log_tid: int | None,
        notify_thread_ids: Sequence[int],
        update_extra: dict[str, Any],
        event_name: str,
    ) -> None:
        await self._commit_offset_and_notice(
            log_tid if log_tid is not None else GENERAL_THREAD_ID,
            "restart",
            notify_thread_ids=notify_thread_ids,
            extra=update_extra,
        )
        proc = await asyncio.create_subprocess_exec(
            self.config.systemctl_bin,
            "--user",
            "restart",
            "--no-block",
            "agy-bridge.service",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr_b = await proc.communicate()
        err = (
            stderr_b.decode("utf-8", errors="replace").strip()
            if proc.returncode != 0
            else None
        )
        self._log_action(
            event_name,
            tid=log_tid,
            notify_thread_ids=list(notify_thread_ids),
            returncode=proc.returncode,
            ok=(proc.returncode == 0),
            error=err,
            **update_extra,
            level=(logging.INFO if proc.returncode == 0 else logging.WARNING),
        )
        if proc.returncode != 0 and log_tid is not None:
            await self._send_plain(
                log_tid,
                f"⚠️ systemctl restart returned {proc.returncode}: {err or 'exiting process'}",
            )
        self._stop_event.set()

    async def _execute_idle_restart(self) -> None:
        async with self._restart_lock:
            if (
                not self._idle_restart_pending
                or self._stop_event.is_set()
                or not self._is_idle_for_restart()
            ):
                return
            if self._idle_restart_check_update and self._idle_restart_update_extra is None:
                self._idle_restart_update_extra = await self._run_restart_update_check(
                    reason="idle_restart"
                )
            blockers = self._idle_restart_blockers()
            if not self._idle_restart_pending or self._stop_event.is_set():
                return
            if not self._is_idle_for_restart(blockers):
                self._log_action(
                    "idle_restart_deferred",
                    after_update_check=True,
                    **blockers,
                )
                return
            notify_tids = list(self._idle_restart_notify_tids)
            update_extra = dict(self._idle_restart_update_extra or {})
            self._idle_restart_pending = False
            self._idle_restart_notify_tids.clear()
            self._idle_restart_update_extra = None
            self._restarting = True
            try:
                await self._execute_systemctl_restart(
                    log_tid=(notify_tids[0] if notify_tids else None),
                    notify_thread_ids=notify_tids,
                    update_extra=update_extra,
                    event_name="idle_restart_executed",
                )
            finally:
                self._restarting = False

    async def _cmd_restart_idle(self, thread_id: int) -> None:
        with self._track_in_flight():
            res = await self._manage_idle_restart(
                mode="schedule",
                notify_thread_ids=[thread_id],
                check_update=True,
                exclude_self_in_flight=1,
            )
            blockers = res["blockers"]
            if self._is_idle_for_restart(blockers):
                msg = "🔄 Bridge is quiet — restarting now. You'll get a confirmation here once it's back."
            elif res["already_pending"]:
                wait_str = self._format_idle_blockers(blockers)
                msg = (
                    f"⏳ Restart-when-quiet is already pending (waiting on {html.escape(wait_str)}) — "
                    "this topic will also be notified once restarted. "
                    "Send <code>/restart cancel</code> to cancel or <code>/restart</code> to restart now."
                )
            else:
                wait_str = self._format_idle_blockers(blockers)
                msg = (
                    f"⏳ Restart scheduled when quiet (currently waiting on {html.escape(wait_str)}). "
                    "New turns will continue to be accepted and delay the restart; "
                    "you'll get a confirmation here once it restarts. "
                    "Send <code>/restart cancel</code> to cancel or <code>/restart</code> to restart now."
                )
            await self._send_html(thread_id, msg)

    async def _cmd_restart_cancel(self, thread_id: int) -> None:
        res = await self._manage_idle_restart(mode="cancel")
        if res["cancelled"]:
            await self._send_plain(thread_id, "✅ Cancelled pending restart-when-quiet.")
        else:
            await self._send_plain(thread_id, "No restart-when-quiet is currently scheduled.")

    async def _cmd_restart(self, thread_id: int) -> None:
        self._cancel_idle_restart_task()
        norm_tid = self.workspaces.normalize_thread_id(thread_id)
        notify_tids = [norm_tid]
        for extra_tid in self._idle_restart_notify_tids:
            if extra_tid not in notify_tids:
                notify_tids.append(extra_tid)
        self._idle_restart_pending = False
        self._idle_restart_notify_tids.clear()
        self._idle_restart_update_extra = None

        async with self._restart_lock:
            self._restarting = True
            try:
                await self._send_html(
                    thread_id,
                    "🔄 Checking for <code>agy</code> updates and restarting <code>agy-bridge.service</code>...",
                )
                update_extra = await self._run_restart_update_check(reason="cmd_restart")
                await self._execute_systemctl_restart(
                    log_tid=thread_id,
                    notify_thread_ids=notify_tids,
                    update_extra=update_extra,
                    event_name="cmd_restart",
                )
            finally:
                self._restarting = False

    async def _cmd_reboot(self, thread_id: int) -> None:
        await self._commit_offset_and_notice(thread_id, "reboot")
        await self._send_plain(thread_id, "🔁 Initiating system reboot...")
        proc = await asyncio.create_subprocess_exec(
            self.config.sudo_bin,
            "-n",
            self.config.systemctl_bin,
            "reboot",
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        _, stderr_b = await proc.communicate()
        err = stderr_b.decode("utf-8", errors="replace").strip() if proc.returncode != 0 else None
        self._log_action(
            "cmd_reboot",
            tid=thread_id,
            returncode=proc.returncode,
            ok=(proc.returncode == 0),
            error=err,
            level=(logging.INFO if proc.returncode == 0 else logging.WARNING),
        )
        if proc.returncode != 0:
            self.store.delete_meta("pending_startup_notice")
            await self._send_plain(
                thread_id,
                "❌ Passwordless reboot is not configured.\n"
                f"Error: {err or f'exit {proc.returncode}'}\n\n"
                "To enable /reboot, create /etc/sudoers.d/agy-reboot (mode 0440) with:\n"
                "agy ALL=(root) NOPASSWD: /usr/bin/systemctl reboot",
            )
            return
        self._stop_event.set()
