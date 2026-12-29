"""Live turn status message updater and typing indicator manager."""

from __future__ import annotations

import asyncio
import logging
import time
from typing import TYPE_CHECKING, Any

from telegram.error import BadRequest, RetryAfter

from agy_bridge.core.topic_state import TopicState
from agy_bridge.core.trace import preview_text
from agy_bridge.core.workspace import GENERAL_THREAD_ID
from agy_bridge.telegram.helpers import (
    TELEGRAM_SAFE_TEXT_LEN,
    chat_action_thread_kwargs,
    edit_message_safe,
    markdown_to_telegram_html,
    record_retry_after,
    remaining_retry_wait,
    send_message_safe,
)

if TYPE_CHECKING:
    from agy_bridge.core.app import AgyBridge

LOGGER = logging.getLogger("agy-bridge")


class _TurnStatusUpdater:
    """Manages live status message edits and typing indicator for a single turn."""

    _COALESCE_SECONDS = 0.15

    def __init__(self, bridge: AgyBridge, state: TopicState) -> None:
        self._bridge = bridge
        self._state = state
        self._tid = state.thread_id
        self._chat_id = bridge.config.allowed_chat_id
        self.status_msg_id: int | None = None
        self._has_sent_status = False
        self._last_edit_at = 0.0
        self._last_status_text: str | None = None
        self._desired: str | None = None
        self._dirty = asyncio.Event()
        self._urgent = asyncio.Event()
        self._stop_ev = asyncio.Event()
        self._lock = asyncio.Lock()
        self._typing_task: asyncio.Task[None] | None = None
        self._writer_task: asyncio.Task[None] | None = None

    @staticmethod
    def _clean_truncate(text: str, limit: int) -> str:
        if len(text) <= limit:
            return text
        cut = text[: max(1, limit - 1)]
        for sep in ("\n", " "):
            idx = cut.rfind(sep)
            if idx >= len(cut) // 2:
                cut = cut[:idx]
                break
        return cut.rstrip() + "…"

    @classmethod
    def _render_html(cls, markdown_text: str) -> str:
        text = markdown_text
        if len(text) > TELEGRAM_SAFE_TEXT_LEN:
            if "\n" in text:
                head, last_line = text.rsplit("\n", 1)
                if last_line.startswith("→ "):
                    footer = f"\n{last_line}"
                    budget = TELEGRAM_SAFE_TEXT_LEN - len(footer)
                    if budget >= 200:
                        text = f"{cls._clean_truncate(head, budget)}{footer}"
                    else:
                        text = cls._clean_truncate(text, TELEGRAM_SAFE_TEXT_LEN)
                else:
                    text = cls._clean_truncate(text, TELEGRAM_SAFE_TEXT_LEN)
            else:
                text = cls._clean_truncate(text, TELEGRAM_SAFE_TEXT_LEN)
        return markdown_to_telegram_html(text)

    def _cancel_typing_task(self) -> None:
        task = self._typing_task
        if task is not None and not task.done():
            task.cancel()
        self._typing_task = None

    def _can_send_writing_typing(self) -> bool:
        return (
            not self._stop_ev.is_set()
            and self._state.turn_busy
            and not self._bridge._stop_event.is_set()
            and self._is_writing_display(self._desired or "")
        )

    async def _send_typing(self) -> bool:
        if (
            not self._can_send_writing_typing()
            or remaining_retry_wait(self._chat_id) > 0
        ):
            return False
        t_kw = chat_action_thread_kwargs(self._tid)
        used_thread_id = t_kw.get("message_thread_id")
        try:
            try:
                await self._bridge.app.bot.send_chat_action(
                    chat_id=self._chat_id,
                    action="typing",
                    **t_kw,
                )
            except BadRequest:
                if used_thread_id != GENERAL_THREAD_ID:
                    raise
                used_thread_id = None
                await self._bridge.app.bot.send_chat_action(
                    chat_id=self._chat_id,
                    action="typing",
                )
            self._trace_event(
                "typing_sent",
                reason="writing_response",
                sent_thread_id=used_thread_id,
            )
            return True
        except RetryAfter as exc:
            record_retry_after(self._chat_id, exc.retry_after)
            return False
        except Exception as exc:
            LOGGER.debug(
                "send_chat_action(typing) failed for topic %s: %s",
                self._tid,
                exc,
            )
            return False

    async def _typing_refresh_loop(self) -> None:
        while self._can_send_writing_typing():
            try:
                await asyncio.sleep(4.5)
            except asyncio.CancelledError:
                return
            if not self._can_send_writing_typing():
                return
            await self._send_typing()

    def _restart_writing_typing_refresh(self) -> None:
        self._cancel_typing_task()
        if self._can_send_writing_typing():
            self._typing_task = asyncio.create_task(self._typing_refresh_loop())

    def _trace_event(self, event: str, **fields: Any) -> None:
        self._bridge.trace.log("status", event, tid=self._tid, **fields)

    @staticmethod
    def _is_immediate_status(step_desc: str) -> bool:
        return (
            step_desc == "✍️ Writing response..."
            or step_desc.endswith("\n→ ✍️ Writing response...")
            or step_desc.endswith("\n\n→ ✍️ Writing response...")
        )

    @classmethod
    def _is_writing_display(cls, display: str) -> bool:
        return cls._is_immediate_status(display.removeprefix("⏳ "))

    def _next_delay(self) -> float:
        """Compute wait before the next write: zero for initial/urgent send, coalesced otherwise."""
        if self.status_msg_id is None or self._urgent.is_set():
            return 0.0
        active_cnt = max(1, sum(1 for s in self._bridge.topics.values() if s.turn_busy))
        throttle = self._bridge.config.status_throttle
        effective = (
            throttle
            if active_cnt <= 1
            else max(throttle, throttle * active_cnt * 2.0)
        )
        throttle_rem = max(0.0, effective - (time.monotonic() - self._last_edit_at))
        coalesce = min(self._COALESCE_SECONDS, throttle)
        return max(throttle_rem, coalesce)

    def _pending_display(self) -> str | None:
        """Return the desired status text if a Telegram update is still needed."""
        if self._stop_ev.is_set() or not self._state.turn_busy or self._desired is None:
            return None
        if self._desired == self._last_status_text and self.status_msg_id is not None:
            return None
        return self._desired

    async def _apply(self) -> None:
        should_trigger_typing = False
        async with self._lock:
            display = self._pending_display()
            if display is None:
                return
            wait_s = remaining_retry_wait(self._chat_id)
            if wait_s > 0:
                self._trace_event("status_skipped_retry_wait", wait_s=round(wait_s, 2))
                return
            rendered = self._render_html(display)
            if self.status_msg_id is None:
                is_replacement = self._has_sent_status
                try:
                    sent = await send_message_safe(
                        self._bridge.app.bot,
                        self._chat_id,
                        self._tid,
                        rendered,
                        parse_mode="HTML",
                        disable_notification=is_replacement,
                        retry_on_flood=False,
                    )
                except Exception as exc:
                    LOGGER.warning("Failed sending initial status message: %s", exc)
                    return
                if sent is not None:
                    self.status_msg_id = sent.message_id
                    self._has_sent_status = True
                    self._bridge.store.note_message_id(self._tid, self.status_msg_id)
                    self._bridge.store.set_active_turn_status_msg_id(
                        self._tid, self.status_msg_id
                    )
                    self._last_edit_at = time.monotonic()
                    self._last_status_text = display
                    self._trace_event(
                        "status_sent",
                        msg_id=self.status_msg_id,
                        reason=("post_mid_turn" if is_replacement else "initial"),
                        chars=len(rendered),
                        preview=preview_text(display, 100),
                    )
                    should_trigger_typing = self._is_writing_display(display)
            elif not self._bridge.store.is_latest_message(self._tid, self.status_msg_id):
                try:
                    sent_new = await send_message_safe(
                        self._bridge.app.bot,
                        self._chat_id,
                        self._tid,
                        rendered,
                        parse_mode="HTML",
                        disable_notification=True,
                        retry_on_flood=False,
                    )
                except Exception:
                    return
                if sent_new is None:
                    return
                old_id = self.status_msg_id
                self.status_msg_id = sent_new.message_id
                self._bridge.store.note_message_id(self._tid, self.status_msg_id)
                self._bridge.store.set_active_turn_status_msg_id(
                    self._tid, self.status_msg_id
                )
                self._last_edit_at = time.monotonic()
                self._last_status_text = display
                self._trace_event(
                    "status_sent",
                    msg_id=self.status_msg_id,
                    reason="reanchor",
                    old_msg_id=old_id,
                    chars=len(rendered),
                    preview=preview_text(display, 100),
                )
                await self._bridge._retire_old_status_message(
                    old_id, "↪️ Continued below."
                )
                should_trigger_typing = self._is_writing_display(display)
            else:
                self._last_edit_at = time.monotonic()
                try:
                    edited = await edit_message_safe(
                        self._bridge.app.bot,
                        self._chat_id,
                        self.status_msg_id,
                        rendered,
                        parse_mode="HTML",
                        retry_on_flood=False,
                    )
                    self._trace_event(
                        "status_edited",
                        msg_id=self.status_msg_id,
                        ok=edited is not None,
                        chars=len(rendered),
                        preview=preview_text(display, 100),
                    )
                    if edited is not None:
                        self._last_status_text = display
                        should_trigger_typing = self._is_writing_display(display)
                except Exception:
                    pass

        if should_trigger_typing:
            if await self._send_typing():
                self._restart_writing_typing_refresh()
        elif not self._is_writing_display(self._desired or ""):
            self._cancel_typing_task()

    async def _writer_loop(self) -> None:
        """Single background writer that reconciles `_desired` to Telegram with coalescing."""
        while not self._stop_ev.is_set() and self._state.turn_busy:
            await self._dirty.wait()
            self._dirty.clear()
            if self._pending_display() is None:
                self._urgent.clear()
                continue
            delay = self._next_delay()
            if delay > 0:
                stop_task = asyncio.create_task(self._stop_ev.wait())
                urgent_task = asyncio.create_task(self._urgent.wait())
                try:
                    _done, pending = await asyncio.wait(
                        (stop_task, urgent_task),
                        timeout=delay,
                        return_when=asyncio.FIRST_COMPLETED,
                    )
                    for task in pending:
                        task.cancel()
                    if pending:
                        await asyncio.gather(*pending, return_exceptions=True)
                except asyncio.CancelledError:
                    for task in (stop_task, urgent_task):
                        if not task.done():
                            task.cancel()
                    await asyncio.gather(
                        stop_task, urgent_task, return_exceptions=True
                    )
                    raise
                if self._stop_ev.is_set():
                    break
                self._dirty.clear()
            self._urgent.clear()
            await self._apply()

    async def on_progress(
        self, step_desc: str, *, immediate: bool = False
    ) -> None:
        if self._stop_ev.is_set():
            return
        display = f"⏳ {step_desc}"
        self._desired = display
        if not self._is_writing_display(display):
            self._cancel_typing_task()
        if display == self._last_status_text and self.status_msg_id is not None:
            self._trace_event(
                "status_progress",
                msg_id=self.status_msg_id,
                action="dedup",
                preview=preview_text(display, 100),
            )
            return
        is_immediate = immediate or self._is_immediate_status(step_desc)
        if is_immediate:
            self._urgent.set()
        if self._writer_task is None or self._writer_task.done():
            self._writer_task = asyncio.create_task(self._writer_loop())
        self._dirty.set()
        trace_fields: dict[str, Any] = {
            "msg_id": self.status_msg_id,
            "action": "queued",
            "preview": preview_text(display, 100),
        }
        if is_immediate:
            trace_fields["immediate"] = True
        self._trace_event("status_progress", **trace_fields)

    async def stop(self) -> None:
        self._stop_ev.set()
        self._urgent.set()
        self._dirty.set()
        typing_task = self._typing_task
        self._cancel_typing_task()
        for bg_task in (typing_task, self._writer_task):
            if bg_task is not None:
                try:
                    await bg_task
                except asyncio.CancelledError:
                    pass
        late_typing = self._typing_task
        if late_typing is not None:
            self._cancel_typing_task()
            try:
                await late_typing
            except asyncio.CancelledError:
                pass

    async def reset_below_mid_turn(
        self, status_text: str | None = "⏳ Working..."
    ) -> None:
        async with self._lock:
            self._desired = None
            self._urgent.clear()
            self._dirty.clear()
            self._cancel_typing_task()
            old_id = self.status_msg_id
            self.status_msg_id = None
            self._last_status_text = None
            self._has_sent_status = True
            if old_id is not None:
                await self._bridge._retire_old_status_message(old_id)
            self._bridge.store.set_active_turn_status_msg_id(self._tid, None)
            if (
                not status_text
                or not self._state.turn_busy
                or remaining_retry_wait(self._chat_id) > 0
            ):
                self._trace_event(
                    "status_reset_below_mid_turn",
                    old_msg_id=old_id,
                    new_msg_id=None,
                    text=status_text,
                )
                return
            try:
                sent_new = await send_message_safe(
                    self._bridge.app.bot,
                    self._chat_id,
                    self._tid,
                    self._render_html(status_text),
                    parse_mode="HTML",
                    disable_notification=True,
                    retry_on_flood=False,
                )
            except Exception:
                self._trace_event(
                    "status_reset_below_mid_turn",
                    old_msg_id=old_id,
                    new_msg_id=None,
                    text=status_text,
                )
                return
            if sent_new is not None:
                self.status_msg_id = sent_new.message_id
                self._bridge.store.note_message_id(self._tid, self.status_msg_id)
                self._bridge.store.set_active_turn_status_msg_id(
                    self._tid, self.status_msg_id
                )
                self._last_edit_at = time.monotonic()
                self._last_status_text = status_text
            self._trace_event(
                "status_reset_below_mid_turn",
                old_msg_id=old_id,
                new_msg_id=self.status_msg_id,
                text=status_text,
            )
