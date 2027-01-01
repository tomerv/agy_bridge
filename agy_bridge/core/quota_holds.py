"""Quota exhaustion detection, hold persistence, auto-resume timers, and pruning."""

from __future__ import annotations

import asyncio
import html
import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup
from telegram.error import BadRequest

from agy_bridge.core.store import SENDER_BOT_BRIDGE

from agy_bridge.core.topic_state import (
    DEFAULT_QUOTA_AUTO_RESUME,
    MAX_AUTO_RESUME_ATTEMPTS,
    QUOTA_DEFAULT_WAIT_SECONDS,
    QUOTA_RESUME_IN_PROGRESS_PROMPT,
    QUOTA_RESUME_PENDING_PREFIX,
    QueueItem,
    TopicState,
    _html_to_preview,
    _queue_item_from_dict,
    _queue_item_to_dict,
    _render_prompt_from_parts,
    is_quota_warning_candidate,
    parse_quota_exceeded,
)
from agy_bridge.telegram.formatters import find_depleted_quota
from agy_bridge.telegram.helpers import edit_message_safe, format_exception_text

LOGGER = logging.getLogger("agy-bridge")


class QuotaHoldMixin:
    """Mixin managing quota-exhausted pause holds, timers, and deleted-message pruning."""

    @staticmethod
    def _format_wait_short(seconds: float) -> str:
        secs = max(0, int(round(seconds)))
        if secs < 60:
            return f"{secs}s" if secs > 0 else "now"
        total_mins = (secs + 30) // 60
        hours, mins = divmod(total_mins, 60)
        days, hours = divmod(hours, 24)
        parts: list[str] = []
        if days:
            parts.append(f"{days}d")
        if hours:
            parts.append(f"{hours}h")
        if mins or not parts:
            parts.append(f"{mins}m")
        return " ".join(parts)

    def _quota_hold_markup(
        self, thread_id: int, auto_resume: bool
    ) -> InlineKeyboardMarkup:
        toggle_btn = (
            InlineKeyboardButton(
                "⏸ Cancel scheduled auto-resume",
                callback_data=f"qr:unschedule:{thread_id}",
            )
            if auto_resume
            else InlineKeyboardButton(
                "🔄 Schedule auto-resume when quota resets",
                callback_data=f"qr:schedule:{thread_id}",
            )
        )
        return InlineKeyboardMarkup([[toggle_btn]])

    def _format_quota_hold_html(
        self,
        hold: dict[str, Any],
        queued_count: int,
        *,
        resolved_note: str | None = None,
    ) -> str:
        rem = max(0.0, float(hold["reset_at"]) - time.time())
        wait_str = self._format_wait_short(rem)
        reset_hhmm = datetime.fromtimestamp(float(hold["reset_at"])).strftime("%H:%M")
        reason = str(hold.get("reason_text") or "").strip()
        if resolved_note is not None:
            lines = [
                "⚠️ <b>Quota reached</b>",
                f"Estimated reset was around <code>{html.escape(reset_hhmm)}</code>.",
            ]
            if reason:
                lines.append(f"<i>{html.escape(reason)}</i>")
            lines.append(resolved_note)
            return "\n\n".join(lines)

        scheduled = bool(hold["auto_resume"])
        header = (
            "⏳ <b>Quota reached — auto-resume scheduled</b>"
            if scheduled
            else "⚠️ <b>Quota reached</b>"
        )
        action_line = (
            f"Will automatically resume in ~<b>{html.escape(wait_str)}</b> "
            f"(around <code>{html.escape(reset_hhmm)}</code>)."
            if scheduled
            else f"Estimated reset in ~<b>{html.escape(wait_str)}</b> "
            f"(around <code>{html.escape(reset_hhmm)}</code>). "
            "Tap below to schedule auto-resume, or send <code>/resume</code> when ready."
        )
        lines = [header, action_line]
        if reason:
            lines.append(f"<i>{html.escape(reason)}</i>")
        q_note = "📥 All messages you send here while paused will be queued and not lost."
        if queued_count > 0:
            q_note += f" <b>({queued_count} follow-up message(s) queued)</b>"
        lines.append(q_note)
        return "\n\n".join(lines)

    async def _finalize_quota_hold_notice(
        self,
        hold: dict[str, Any],
        resolved_note: str,
        queued_count: int = 0,
    ) -> None:
        notice_id = hold.get("notice_msg_id")
        if not isinstance(notice_id, int):
            return
        updated_html = self._format_quota_hold_html(
            hold, queued_count, resolved_note=resolved_note
        )
        try:
            edited = await edit_message_safe(
                self.app.bot,
                self.config.allowed_chat_id,
                notice_id,
                updated_html,
                parse_mode="HTML",
                reply_markup=InlineKeyboardMarkup([]),
            )
            if edited is not None:
                preview_txt = _html_to_preview(updated_html)
                self._record_sent_message(
                    edited,
                    int(hold["thread_id"]),
                    SENDER_BOT_BRIDGE,
                    preview_txt,
                    kind="text",
                    full_text=preview_txt,
                    edited=True,
                )
        except Exception:
            pass

    async def _refresh_quota_hold_notice(
        self,
        thread_id: int,
        hold: dict[str, Any],
        queued_count: int | None = None,
        *,
        notice_msg_id: int | None = None,
        fallback_msg: Any = None,
        record_edit: bool = False,
        retry_on_flood: bool = True,
    ) -> None:
        target_id = (
            notice_msg_id if isinstance(notice_msg_id, int) else hold.get("notice_msg_id")
        )
        if not isinstance(target_id, int):
            return
        q_cnt = (
            queued_count
            if queued_count is not None
            else len(self.store.list_topic_queues().get(thread_id, ()))
        )
        updated_html = self._format_quota_hold_html(hold, q_cnt)
        markup = self._quota_hold_markup(thread_id, bool(hold.get("auto_resume")))
        try:
            edited = await edit_message_safe(
                self.app.bot,
                self.config.allowed_chat_id,
                target_id,
                updated_html,
                parse_mode="HTML",
                reply_markup=markup,
                retry_on_flood=retry_on_flood,
            )
            if record_edit and (edited is not None or fallback_msg is not None):
                preview_txt = _html_to_preview(updated_html)
                self._record_sent_message(
                    edited or fallback_msg,
                    thread_id,
                    SENDER_BOT_BRIDGE,
                    preview_txt,
                    kind="text",
                    full_text=preview_txt,
                    edited=True,
                )
        except Exception:
            if record_edit:
                raise

    def _cancel_quota_timer(self, thread_id: int) -> None:
        task = self._quota_timers.pop(thread_id, None)
        if task is not None and task is not asyncio.current_task() and not task.done():
            task.cancel()

    def _arm_quota_timer(self, thread_id: int, reset_at: float) -> None:
        self._cancel_quota_timer(thread_id)

        async def _wait_and_release() -> None:
            delay = max(0.0, reset_at - time.time())
            if delay > 0:
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=delay)
                    return
                except asyncio.TimeoutError:
                    pass
            if self._stop_event.is_set():
                return
            self._quota_timers.pop(thread_id, None)
            await self._release_quota_hold(thread_id, reason="timer")

        self._quota_timers[thread_id] = asyncio.create_task(_wait_and_release())

    async def _message_exists_in_telegram(self, msg_id: int) -> bool:
        """Silently probe whether a user message still exists via an empty reaction."""
        try:
            await self.app.bot.set_message_reaction(
                chat_id=self.config.allowed_chat_id,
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
            LOGGER.debug(
                "Ignoring non-deletion BadRequest probing message %s: %s",
                msg_id,
                exc,
            )
            return True
        except Exception as exc:
            LOGGER.debug(
                "Failed probing existence of message %s (%s); keeping message",
                msg_id,
                exc,
            )
            return True

    async def _prune_deleted_source_msgs(
        self, source_msgs: list[dict[str, Any]]
    ) -> tuple[list[dict[str, Any]], int]:
        """Filter out originating Telegram messages that were deleted while queued."""
        kept: list[dict[str, Any]] = []
        deleted = 0
        for part in source_msgs:
            mid = part.get("msg_id")
            if isinstance(mid, int) and not isinstance(mid, bool) and mid > 0:
                if not await self._message_exists_in_telegram(mid):
                    self.store.mark_messages_deleted([mid])
                    deleted += 1
                    continue
            kept.append(dict(part))
        return kept, deleted

    async def _check_quota_exceeded(
        self,
        ws: Path,
        model_spec: dict[str, Any] | None,
        final_text: str,
        error: str | None,
    ) -> tuple[str, float] | None:
        if not is_quota_warning_candidate(final_text, error):
            return None
        try:
            usage = await self.runner.get_usage(cwd=ws)
        except Exception as exc:
            LOGGER.debug(
                "Failed querying /usage for quota check (%s); falling back",
                format_exception_text(exc),
            )
            fallback = parse_quota_exceeded(final_text, error)
            if fallback is None:
                return None
            reason, wait_s = fallback
            delay = wait_s if wait_s is not None else QUOTA_DEFAULT_WAIT_SECONDS
            return reason, time.time() + delay + self._quota_buffer_seconds

        self._record_weekly_reset_from_usage(usage)
        depleted = find_depleted_quota(usage, model_spec)
        if depleted is None:
            return None
        now = time.time()
        reset_ts = depleted.get("reset_ts")
        if isinstance(reset_ts, (int, float)) and float(reset_ts) > now:
            reset_at = float(reset_ts) + self._quota_buffer_seconds
        else:
            fallback = parse_quota_exceeded(final_text, error)
            if fallback is not None and fallback[1] is not None:
                reset_at = now + fallback[1] + self._quota_buffer_seconds
            else:
                reset_at = now + QUOTA_DEFAULT_WAIT_SECONDS
        reason_text = (final_text or "").strip() or (
            f"{depleted['group']} {'/'.join(depleted['buckets'])} quota depleted"
        )
        return reason_text, reset_at

    async def _enter_quota_hold(
        self,
        state: TopicState,
        *,
        kind: str,
        raw_prompt: str,
        steered: bool,
        had_work: bool,
        before_snap: dict[Path, tuple[int, int]] | None,
        model_spec: dict[str, Any] | None,
        status_msg_id: int | None,
        reason_text: str,
        reset_at: float,
        auto_resume: bool,
        retry_count: int,
        source_msgs: list[dict[str, Any]] | None = None,
        text_prefix: str | None = None,
    ) -> None:
        tid = state.thread_id
        self._ensure_topic_provisioned(tid)
        cap_reached = auto_resume and retry_count >= MAX_AUTO_RESUME_ATTEMPTS
        if cap_reached:
            auto_resume = False

        # Move any in-memory queued items into SQLite so _topic_worker stays paused.
        pending_dicts: list[dict[str, Any]] = [
            _queue_item_to_dict(c) for c in state.carried_prompts if c.text
        ]
        state.carried_prompts.clear()
        state.carried_steered = None
        while not state.queue.empty():
            qitem = await state.queue.get()
            pending_dicts.append(_queue_item_to_dict(qitem))
        self.store.set_topic_queue(tid, pending_dicts)

        quota_group = (
            str(model_spec.get("quota_group"))
            if isinstance(model_spec, dict) and model_spec.get("quota_group")
            else None
        )
        self.store.upsert_quota_hold(
            tid,
            kind=kind,
            prompt=raw_prompt,
            steered=steered,
            had_work=had_work,
            outbox_snap=before_snap,
            quota_group=quota_group,
            reset_at=reset_at,
            auto_resume=auto_resume,
            retry_count=retry_count,
            notice_msg_id=None,
            reason_text=reason_text,
            source_msgs=source_msgs,
            text_prefix=text_prefix,
        )

        if status_msg_id is not None:
            await self._retire_old_status_message(status_msg_id)

        hold = self.store.get_quota_hold(tid) or {
            "thread_id": tid,
            "reset_at": reset_at,
            "auto_resume": auto_resume,
            "reason_text": reason_text,
        }
        queued_cnt = len(self.store.list_topic_queues().get(tid, ()))
        msg_html = self._format_quota_hold_html(hold, queued_cnt)
        if cap_reached:
            msg_html += "\n\n⚠️ <i>Automatic retries stopped after reaching the retry limit; send /resume when ready.</i>"
        sent = await self._send_html(
            tid,
            msg_html,
            reply_markup=self._quota_hold_markup(tid, auto_resume),
        )
        notice_id = getattr(sent, "message_id", None)
        if isinstance(notice_id, int):
            self.store.set_quota_hold_auto_resume(
                tid, auto_resume, notice_msg_id=notice_id
            )
        if auto_resume:
            self._arm_quota_timer(tid, reset_at)
        wait_s = round(max(0.0, reset_at - time.time()), 1)
        self._log_action(
            "quota_hold_entered",
            tid=tid,
            reset_in_s=wait_s,
            auto_resume=auto_resume,
            retry_count=retry_count,
            had_work=had_work,
            quota_group=quota_group,
        )

    async def _release_quota_hold(self, thread_id: int, *, reason: str) -> bool:
        self._cancel_quota_timer(thread_id)
        hold = self.store.get_quota_hold(thread_id)
        if hold is None:
            return False
        ws = self._ensure_topic_provisioned(thread_id)
        queued_raw = list(self.store.list_topic_queues().get(thread_id, ()))

        if reason == "timer" and hold.get("quota_group") != "__simulated__":
            model_spec = self.store.get_topic_model(thread_id) or (
                {"quota_group": hold["quota_group"]}
                if hold.get("quota_group")
                else None
            )
            try:
                usage = await self.runner.get_usage(cwd=ws)
            except Exception as exc:
                LOGGER.debug(
                    "Timer /usage check failed for topic %s (%s); releasing hold",
                    thread_id,
                    format_exception_text(exc),
                )
                usage = None
            if self._stop_event.is_set():
                return False
            if usage is not None:
                self._record_weekly_reset_from_usage(usage)
                depleted = find_depleted_quota(usage, model_spec)
                cur_retry = int(hold.get("retry_count") or 0)
                if depleted is not None and cur_retry < MAX_AUTO_RESUME_ATTEMPTS:
                    now = time.time()
                    reset_ts = depleted.get("reset_ts")
                    next_reset = (
                        float(reset_ts) + self._quota_buffer_seconds
                        if isinstance(reset_ts, (int, float))
                        and float(reset_ts) > now
                        else now + QUOTA_DEFAULT_WAIT_SECONDS
                    )
                    next_retry_cnt = cur_retry + 1
                    notice_id = hold.get("notice_msg_id")
                    self.store.upsert_quota_hold(
                        thread_id,
                        kind=hold["kind"],
                        prompt=str(hold.get("prompt") or ""),
                        steered=bool(hold.get("steered")),
                        had_work=bool(hold.get("had_work")),
                        outbox_snap=hold.get("outbox_snap"),
                        quota_group=hold.get("quota_group"),
                        reset_at=next_reset,
                        auto_resume=True,
                        retry_count=next_retry_cnt,
                        notice_msg_id=notice_id if isinstance(notice_id, int) else None,
                        reason_text=str(hold.get("reason_text") or ""),
                        source_msgs=hold.get("source_msgs") or None,
                        text_prefix=hold.get("text_prefix"),
                    )
                    self._arm_quota_timer(thread_id, next_reset)
                    updated_hold = self.store.get_quota_hold(thread_id) or {
                        **hold,
                        "reset_at": next_reset,
                        "auto_resume": True,
                    }
                    await self._refresh_quota_hold_notice(
                        thread_id,
                        updated_hold,
                        len(queued_raw),
                        notice_msg_id=notice_id if isinstance(notice_id, int) else None,
                    )
                    rearm_wait_s = round(max(0.0, next_reset - time.time()), 1)
                    self._log_action(
                        "quota_hold_rearmed",
                        tid=thread_id,
                        retry_count=next_retry_cnt,
                        reset_in_s=rearm_wait_s,
                    )
                    return False

        # Prune any messages deleted by the user while the hold was active.
        total_deleted = 0
        hold_deleted = False
        raw_prompt = str(hold.get("prompt") or "")
        hold_source_msgs = list(hold.get("source_msgs") or ())
        hold_text_prefix = (
            str(hold["text_prefix"])
            if isinstance(hold.get("text_prefix"), str)
            else None
        )
        if hold["kind"] == "prompt" and not hold.get("had_work") and hold_source_msgs:
            kept_hold, del_hold = await self._prune_deleted_source_msgs(hold_source_msgs)
            total_deleted += del_hold
            if not kept_hold:
                hold_deleted = True
            elif del_hold > 0:
                hold_source_msgs = kept_hold
                rendered_hold = _render_prompt_from_parts(
                    kept_hold, text_prefix=hold_text_prefix
                )
                if rendered_hold:
                    raw_prompt = rendered_hold
                else:
                    hold_deleted = True

        filtered_queued_raw: list[dict[str, Any]] = []
        for raw_item in queued_raw:
            q_kind = str(raw_item.get("kind") or "prompt")
            if q_kind not in {"prompt", "new", "compact"}:
                continue
            raw_src = raw_item.get("source_msgs")
            if q_kind == "prompt" and isinstance(raw_src, list) and raw_src:
                q_prefix = (
                    str(raw_item["text_prefix"])
                    if isinstance(raw_item.get("text_prefix"), str)
                    else None
                )
                kept_q, del_q = await self._prune_deleted_source_msgs(raw_src)
                total_deleted += del_q
                if not kept_q:
                    continue
                if del_q > 0:
                    rendered_q = _render_prompt_from_parts(
                        kept_q, text_prefix=q_prefix
                    )
                    if not rendered_q:
                        continue
                    raw_item = dict(raw_item)
                    raw_item["source_msgs"] = kept_q
                    raw_item["text"] = rendered_q
                    if raw_item.get("raw_prompt") is not None:
                        raw_item["raw_prompt"] = rendered_q
            filtered_queued_raw.append(raw_item)

        if self._stop_event.is_set():
            return False

        now_hhmm = datetime.now().strftime("%H:%M")
        if hold_deleted and not filtered_queued_raw:
            self.store.set_topic_queue(thread_id, [])
            self.store.clear_quota_hold(thread_id)
            resolved_note = (
                f"🗑️ <b>Held message(s) deleted — nothing to resume "
                f"(<code>{html.escape(now_hhmm)}</code>).</b>"
            )
            await self._finalize_quota_hold_notice(hold, resolved_note)
            self._log_action(
                "quota_hold_released",
                tid=thread_id,
                reason=reason,
                queued_followups=0,
                deleted_count=total_deleted,
                empty_after_deletes=True,
            )
            return True

        state = self._get_topic_state(thread_id)
        next_retry = int(hold.get("retry_count") or 0) + (
            1 if reason == "timer" else 0
        )
        scheduled = bool(hold.get("auto_resume"))

        items_to_enqueue: list[QueueItem] = []
        if not hold_deleted:
            if hold["kind"] == "compact":
                resume_item = QueueItem(
                    kind="compact",
                    thread_id=thread_id,
                    text=raw_prompt,
                    resumed=True,
                    quota_auto_resume=scheduled,
                    quota_retry_count=next_retry,
                    raw_prompt=raw_prompt,
                )
            else:
                conv_id = str(
                    (self.store.get_topic(thread_id) or {}).get("conversation_id") or ""
                ).strip()
                in_progress_resume = bool(hold.get("had_work") and conv_id)
                if in_progress_resume:
                    resume_text = QUOTA_RESUME_IN_PROGRESS_PROMPT
                elif conv_id:
                    resume_text = QUOTA_RESUME_PENDING_PREFIX + raw_prompt
                else:
                    resume_text = raw_prompt
                resume_item = QueueItem(
                    kind="prompt",
                    thread_id=thread_id,
                    text=resume_text,
                    steered=bool(hold.get("steered")) if not hold.get("had_work") else False,
                    resumed=True,
                    quota_auto_resume=scheduled,
                    quota_retry_count=next_retry,
                    raw_prompt=raw_prompt,
                    source_msgs=[] if in_progress_resume else hold_source_msgs,
                    text_prefix=None if in_progress_resume else hold_text_prefix,
                )
            items_to_enqueue.append(resume_item)

        queued_items = [
            q
            for raw_item in filtered_queued_raw
            if (q := _queue_item_from_dict(thread_id, raw_item, waited_in_queue=False))
            is not None
        ]
        if hold_deleted and queued_items:
            queued_items[0].resumed = True
            queued_items[0].quota_auto_resume = scheduled
            queued_items[0].quota_retry_count = next_retry
        items_to_enqueue.extend(queued_items)

        if hold.get("outbox_snap") is not None:
            state.pending_outbox_snap = hold["outbox_snap"]

        self.store.set_topic_queue(
            thread_id, [_queue_item_to_dict(it) for it in items_to_enqueue]
        )
        self.store.clear_quota_hold(thread_id)

        for it in items_to_enqueue:
            await state.queue.put(it)

        if reason == "timer":
            note_head = f"▶️ <b>Resumed automatically at <code>{html.escape(now_hhmm)}</code>.</b>"
        elif reason == "manual":
            note_head = f"▶️ <b>Resumed manually via /resume at <code>{html.escape(now_hhmm)}</code>.</b>"
        elif reason == "user_message":
            note_head = f"▶️ <b>Resumed after reset window on new message at <code>{html.escape(now_hhmm)}</code>.</b>"
        else:
            note_head = f"▶️ <b>Resumed at <code>{html.escape(now_hhmm)}</code>.</b>"
        details: list[str] = []
        if hold_deleted:
            details.append("Original held message was deleted.")
        if queued_items:
            details.append(f"Delivered {len(queued_items)} queued message(s).")
        if total_deleted > 0:
            details.append(f"({total_deleted} deleted message(s) skipped.)")
        resolved_note = " ".join([note_head, *details])
        await self._finalize_quota_hold_notice(
            hold, resolved_note, queued_count=len(queued_items)
        )
        self._log_action(
            "quota_hold_released",
            tid=thread_id,
            reason=reason,
            queued_followups=len(queued_items),
            deleted_count=total_deleted,
        )
        return True

    async def _simulate_quota_hold(
        self, thread_id: int, *, reset_in_seconds: float, prompt: str
    ) -> dict[str, Any]:
        """Trigger a controlled local-only quota hold on a topic for interactive testing."""
        tid = self.workspaces.normalize_thread_id(thread_id)
        self._ensure_topic_provisioned(tid)
        state = self._get_topic_state(tid)
        if state.turn_busy:
            raise ValueError(
                "Topic currently has an active turn; wait until it finishes"
            )
        await self._enter_quota_hold(
            state,
            kind="prompt",
            raw_prompt=prompt,
            steered=False,
            had_work=False,
            before_snap=None,
            model_spec={"quota_group": "__simulated__"},
            status_msg_id=None,
            reason_text=(
                f"[SIMULATION] Individual quota reached. "
                f"Resets in {self._format_wait_short(reset_in_seconds)}."
            ),
            reset_at=time.time() + reset_in_seconds,
            auto_resume=DEFAULT_QUOTA_AUTO_RESUME,
            retry_count=0,
        )
        hold = self.store.get_quota_hold(tid)
        if hold is None:
            raise RuntimeError("Failed storing simulated quota hold")
        self._log_action(
            "quota_hold_simulated",
            tid=tid,
            reset_in_seconds=reset_in_seconds,
        )
        return {
            "thread_id": tid,
            "reset_at": hold["reset_at"],
            "notice_msg_id": hold["notice_msg_id"],
        }
