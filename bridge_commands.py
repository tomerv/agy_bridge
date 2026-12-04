"""Telegram slash command handlers and inline callback query handlers."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import time
from datetime import datetime
from pathlib import Path
from typing import Any

import psutil
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.ext import ContextTypes

from formatters import (
    format_size,
    format_status_html,
    format_usage_html,
    read_uptime_str,
    resolve_model_label,
)
from questions import format_question_html, question_markup
from tg_helpers import (
    edit_message_safe,
    extract_message_metadata,
    format_exception_text,
    infer_artifact_kind,
    remaining_retry_wait,
    send_artifact_safe,
    send_message_safe,
    split_text,
)
from topic_state import QueueItem, _html_to_preview

LOGGER = logging.getLogger("agy-bridge")

BOT_COMMANDS = [
    BotCommand("stop", "Abort the active agy run immediately (/stop all clears queue)"),
    BotCommand("resume", "Resume a paused quota hold immediately (with queued messages)"),
    BotCommand("new", "Start a fresh conversation in this topic (keeps files & MEMORY.md)"),
    BotCommand("compact", "Compact the current topic conversation history"),
    BotCommand("status", "Show system load, topic session, model, and queue status"),
    BotCommand("files", "List or re-send artifacts in this topic's outbox"),
    BotCommand("usage", "Show model quota usage (/usage raw for raw JSON)"),
    BotCommand("model", "View or switch the model / Orchestrator pair for this topic"),
    BotCommand("restart", "Restart the service"),
    BotCommand("reboot", "Reboot the machine hosting the service"),
]

_BOT_COMMAND_HTML_DESCRIPTIONS: dict[str, str] = {
    "new": "Start a fresh conversation in this topic (keeps files &amp; <code>MEMORY.md</code>)",
}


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
        topic_label, label_auth = self._extract_topic_label_info(msg)
        self._ensure_topic_provisioned(tid, label=topic_label, overwrite_label=label_auth)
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
                    "cmd_new",
                    tid=tid,
                    action="cleared_quota_hold",
                    discarded=discarded,
                )
            elif kind == "compact":
                existing = list(self.store.list_topic_queues().get(tid, ()))
                if any(item.get("kind") == "compact" for item in existing):
                    self._log_action("cmd_compact", tid=tid, action="dedup_quota_hold")
                    await self._send_plain(
                        tid,
                        "🗜 /compact is already queued while quota resets.",
                        disable_notification=True,
                    )
                    return
                existing.append(
                    {
                        "kind": "compact",
                        "text": arg,
                        "steered": False,
                        "resume_count": 0,
                        "resumed": False,
                        "quota_auto_resume": False,
                        "quota_retry_count": 0,
                        "raw_prompt": None,
                        "source_msgs": [],
                        "text_prefix": None,
                    }
                )
                self.store.set_topic_queue(tid, existing)
                self._log_action("cmd_compact", tid=tid, action="queued_quota_hold")
                await self._send_plain(
                    tid,
                    "🗜 Queued /compact — will run after quota resets.",
                    disable_notification=True,
                )
                return

        state = self._get_topic_state(tid)
        if kind == "compact":
            if state.active_kind == "compact":
                self.trace.log(
                    "bridge",
                    "control_enqueued",
                    tid=tid,
                    kind=kind,
                    busy=state.turn_busy,
                    active_kind=state.active_kind,
                    action="dedup_active",
                )
                self._log_action(
                    f"cmd_{kind}",
                    tid=tid,
                    busy=state.turn_busy,
                    action="dedup_active",
                    emit_trace=False,
                )
                await self._send_plain(
                    tid,
                    "🗜 Compaction is already in progress.",
                    disable_notification=True,
                )
                return
            if state.queue.has_kind("compact"):
                self.trace.log(
                    "bridge",
                    "control_enqueued",
                    tid=tid,
                    kind=kind,
                    busy=state.turn_busy,
                    active_kind=state.active_kind,
                    action="dedup_queued",
                )
                self._log_action(
                    f"cmd_{kind}",
                    tid=tid,
                    busy=state.turn_busy,
                    action="dedup_queued",
                    emit_trace=False,
                )
                await self._send_plain(
                    tid,
                    "🗜 /compact is already queued after the current turn.",
                    disable_notification=True,
                )
                return
        busy_or_queued = state.turn_busy or not state.queue.empty()
        ctrl_action = "queued" if busy_or_queued else "immediate"
        self.trace.log(
            "bridge",
            "control_enqueued",
            tid=tid,
            kind=kind,
            busy=state.turn_busy,
            active_kind=state.active_kind,
            action=ctrl_action,
        )
        self._log_action(
            f"cmd_{kind}",
            tid=tid,
            busy=state.turn_busy,
            action=ctrl_action,
            emit_trace=False,
        )
        await state.queue.put(QueueItem(kind=kind, thread_id=tid, text=arg))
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

    async def _on_cmd_files(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            await self._cmd_files(tid, " ".join(context.args).strip())

    async def _on_cmd_usage(self, update: Update, context: ContextTypes.DEFAULT_TYPE) -> None:
        if (tid := self._authorized_thread(update)) is not None:
            await self._cmd_usage(tid, " ".join(context.args).strip())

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
            await self._cmd_restart(tid)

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
                "user (bridge command)",
                text,
                kind="text",
                full_text=text,
                sent_at=cmd_meta["sent_at"],
            )
        self.trace.log("bridge", "unknown_command", tid=tid, command=cmd_base)
        self._log_action("unknown_command", tid=tid, command=cmd_base, emit_trace=False)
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
                updated_html = self._format_quota_hold_html(updated_hold, queued_cnt)
                if cq.message:
                    await edit_message_safe(
                        self.app.bot,
                        self.config.allowed_chat_id,
                        cq.message.message_id,
                        updated_html,
                        parse_mode="HTML",
                        reply_markup=self._quota_hold_markup(tid, schedule),
                    )
                    preview_txt = _html_to_preview(updated_html)
                    self._record_sent_message(
                        cq.message,
                        tid,
                        "bot (bridge)",
                        preview_txt,
                        kind="text",
                        full_text=preview_txt,
                        edited=True,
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
                    "bot (bridge)",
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
        hold = self.store.get_quota_hold(thread_id)
        if hold is None:
            self._log_action("cmd_resume", tid=thread_id, had_hold=False)
            await self._send_plain(thread_id, "No active quota hold in this topic.")
            return
        self._log_action("cmd_resume", tid=thread_id, had_hold=True)
        await self._release_quota_hold(thread_id, reason="manual")

    async def _cmd_stop(self, thread_id: int, clear_queue: bool = False) -> None:
        self.trace.log("bridge", "cmd_stop", tid=thread_id, clear_queue=clear_queue)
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
                    notice_id = hold.get("notice_msg_id")
                    if isinstance(notice_id, int):
                        try:
                            await edit_message_safe(
                                self.app.bot,
                                self.config.allowed_chat_id,
                                notice_id,
                                self._format_quota_hold_html(updated_hold, queued_cnt),
                                parse_mode="HTML",
                                reply_markup=self._quota_hold_markup(thread_id, False),
                            )
                        except Exception:
                            pass
                    self._log_action(
                        "cmd_stop",
                        tid=thread_id,
                        clear_queue=clear_queue,
                        outcome="quota_hold_disarmed",
                        cleared=0,
                        emit_trace=False,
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
                        emit_trace=False,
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
                    emit_trace=False,
                )
                extra = f" (cleared {cleared_q} queued item(s))" if cleared_q else ""
                await self._send_plain(thread_id, f"🛑 Cancelled quota hold{extra}.")
                return

        state = self.topics.get(thread_id)
        if state is None:
            self._log_action(
                "cmd_stop",
                tid=thread_id,
                clear_queue=clear_queue,
                outcome="idle",
                cleared=0,
                emit_trace=False,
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
                emit_trace=False,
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
                emit_trace=False,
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
                emit_trace=False,
            )
            msg = f"Cleared {cleared} queued item(s)." if cleared else "Nothing is running in this topic."
            await self._send_plain(thread_id, msg)

    async def _cmd_status(self, thread_id: int) -> None:
        t0 = time.monotonic()
        ws = self._ensure_topic_provisioned(thread_id)
        topic_row = self.store.get_topic(thread_id) or {}
        state = self.topics.get(thread_id)
        label = str(topic_row.get("label") or ("General" if thread_id == 1 else f"Topic {thread_id}"))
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
        text = format_status_html(
            label=label,
            uptime=read_uptime_str(),
            cpu_pct=psutil.cpu_percent(interval=None),
            load_str=load_str,
            mem_used_gib=vm.used / (1024**3),
            mem_total_gib=vm.total / (1024**3),
            mem_pct=vm.percent,
            busy_seconds=busy_seconds,
            queue_depth=queue_depth,
            active_topics=sum(1 for s in self.topics.values() if s.turn_busy),
            model_label=model_label,
            workspace=ws,
            conv_id=topic_row.get("conversation_id"),
        )
        await self._send_html(thread_id, text)
        self._log_action(
            "cmd_status",
            tid=thread_id,
            queue_depth=queue_depth,
            busy_seconds=busy_seconds,
            elapsed_ms=round((time.monotonic() - t0) * 1000, 1),
        )

    async def _cmd_files(self, thread_id: int, arg: str) -> None:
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

        async def _finish(final_text: str, *, parse_mode: str | None) -> None:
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
                            "bot (bridge)",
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
                        "Failed editing /usage status message %s: %s",
                        status_msg_id,
                        edit_exc,
                    )
            if parse_mode == "HTML":
                await self._send_html(thread_id, final_text)
            else:
                await self._send_plain(thread_id, final_text)

        try:
            if remaining_retry_wait(self.config.allowed_chat_id) <= 0:
                try:
                    sent = await send_message_safe(
                        self.app.bot,
                        self.config.allowed_chat_id,
                        thread_id,
                        "⏳ Checking usage...",
                        parse_mode=None,
                        retry_on_flood=False,
                    )
                    mid = getattr(sent, "message_id", None)
                    if isinstance(mid, int):
                        status_msg_id = mid
                        self.store.note_message_id(thread_id, status_msg_id)
                except Exception as exc:
                    LOGGER.debug("Failed sending /usage status placeholder: %s", exc)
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
            await _finish(f"⚠️ Failed to query agy /usage: {err_text}", parse_mode=None)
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

            await _finish(_wrap_raw(chunks[0]), parse_mode="HTML")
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

        text = format_usage_html(usage, self.config.low_quota_threshold_percent)
        await _finish(text, parse_mode="HTML")
        self._log_action(
            "cmd_usage",
            tid=thread_id,
            mode=mode_lbl,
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

    async def _commit_offset_and_notice(self, thread_id: int, kind: str) -> None:
        self.store.set_meta(
            "pending_startup_notice", json.dumps({"thread_id": thread_id, "kind": kind})
        )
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

    async def _cmd_restart(self, thread_id: int) -> None:
        await self._send_html(
            thread_id, "🔄 Restarting <code>agy-bridge.service</code>..."
        )
        await self._commit_offset_and_notice(thread_id, "restart")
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
        err = stderr_b.decode("utf-8", errors="replace").strip() if proc.returncode != 0 else None
        self._log_action(
            "cmd_restart",
            tid=thread_id,
            returncode=proc.returncode,
            ok=(proc.returncode == 0),
            error=err,
            level=(logging.INFO if proc.returncode == 0 else logging.WARNING),
        )
        if proc.returncode != 0:
            await self._send_plain(
                thread_id,
                f"⚠️ systemctl restart returned {proc.returncode}: {err or 'exiting process'}",
            )
        self._stop_event.set()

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
