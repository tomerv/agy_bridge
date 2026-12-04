#!/usr/bin/env python3
"""Async Telegram Forum <-> Google Antigravity CLI (agy) coordinator daemon."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import re
import secrets
import signal
import sys
import time
from collections import deque
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import psutil
from telegram import BotCommand, InlineKeyboardButton, InlineKeyboardMarkup, Update
from telegram.error import BadRequest, RetryAfter, TelegramError
from telegram.ext import (
    Application,
    CallbackQueryHandler,
    CommandHandler,
    ContextTypes,
    MessageHandler,
    MessageReactionHandler,
    PollAnswerHandler,
    filters,
)

from agy_runner import AgyRunner
from config import EX_CONFIG, BridgeConfig
from formatters import (
    _parse_iso_utc,
    find_depleted_quota,
    format_size,
    format_status_html,
    format_usage_html,
    read_uptime_str,
    resolve_model_label,
    select_default_model_from_usage,
)
from ipc import BridgeIpcServer
from questions import (
    PendingQuestion,
    QuestionStore,
    format_question_answer,
    format_question_html,
    question_markup,
)
from store import SessionStore
from tg_helpers import (
    chat_action_thread_kwargs,
    edit_message_safe,
    extract_message_metadata,
    extract_message_text,
    extract_quote_text,
    format_exception_text,
    infer_artifact_kind,
    markdown_to_telegram_html,
    record_retry_after,
    remaining_retry_wait,
    render_message_entities,
    send_artifact_safe,
    send_message_safe,
    split_text,
)
from trace_log import TraceLogger, preview_text
from workspace_mgr import GENERAL_THREAD_ID, WorkspaceManager

LOGGER = logging.getLogger("agy-bridge")

MAX_AUTO_RESUME_ATTEMPTS = 3
AUTO_RESUME_PROMPT = (
    "[System notice: The Telegram bridge restarted (due to a service restart, crash, or system reboot) "
    "while your previous turn was still in progress. Check the current state of your work and continue "
    "from where you left off to complete the user's request. If you had already finished and only the "
    "final reply was interrupted, summarize and deliver your completed result.]"
)
QUOTA_RESUME_BUFFER_SECONDS = 15.0
QUOTA_DEFAULT_WAIT_SECONDS = 300.0
QUOTA_RESUME_IN_PROGRESS_PROMPT = (
    "[System notice: Model quota has reset after your previous turn was interrupted mid-task. "
    "Check your current workspace/state and continue from where you left off to finish the user's request.]"
)
QUOTA_RESUME_PENDING_PREFIX = (
    "[System notice: Model quota has reset. Please respond to the user's request below, "
    "which hit the quota limit earlier:]\n\n"
)

_QUOTA_TEXT_RE = re.compile(
    r"^\s*⚠\ufe0f?\s*.*?(?:quota\s+(?:reached|exceeded|limit)|rate\s+limit\s+(?:reached|exceeded))",
    re.IGNORECASE | re.DOTALL,
)
_QUOTA_ERROR_RE = re.compile(
    r"(?:quota\s+(?:reached|exceeded|limit)|resource_exhausted)",
    re.IGNORECASE,
)
_RESET_IN_RE = re.compile(
    r"\bresets?\s+in\s+(?:(\d+)\s*d\s*)?(?:(\d+)\s*h\s*)?(?:(\d+)\s*m\s*)?(?:(\d+)\s*s)?",
    re.IGNORECASE,
)


def _extract_reset_seconds(text: str) -> float | None:
    m = _RESET_IN_RE.search(text)
    if not m or not any(g is not None for g in m.groups()):
        return None
    d, h, mins, s = (int(g or 0) for g in m.groups())
    return float(d * 86400 + h * 3600 + mins * 60 + s)


def is_quota_warning_candidate(
    final_text: str, error: str | None = None
) -> bool:
    """Cheap pre-filter to decide whether `/usage` should be queried for quota exhaustion."""
    stripped = (final_text or "").strip()
    if stripped:
        return (
            len(stripped) <= 300
            and "\n\n" not in stripped
            and stripped.startswith("⚠")
        )
    return bool((error or "").strip())


def parse_quota_exceeded(
    final_text: str, error: str | None = None
) -> tuple[str, float | None] | None:
    """Detect standalone agy quota-exceeded messages/errors and parse optional reset delay."""
    stripped = (final_text or "").strip()
    if stripped:
        if (
            len(stripped) <= 300
            and "\n\n" not in stripped
            and _QUOTA_TEXT_RE.match(stripped)
        ):
            return stripped, _extract_reset_seconds(stripped)
        return None
    err_clean = (error or "").strip()
    if err_clean and _QUOTA_ERROR_RE.search(err_clean):
        return err_clean, _extract_reset_seconds(err_clean)
    return None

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


_HTML_TAG_RE = re.compile(r"<[^>]+>")


def _html_to_preview(text: str) -> str:
    stripped = _HTML_TAG_RE.sub("", text)
    return " ".join(html.unescape(stripped).split())


def _join_prompt_parts(parts: list[str]) -> str:
    non_empty = [p for p in parts if p]
    if not non_empty:
        return ""
    out = non_empty[0]
    for part in non_empty[1:]:
        sep = "\n" if len(out) >= 3800 else "\n\n"
        out = f"{out}{sep}{part}"
    return out


def _seconds_value(val: Any) -> int | None:
    if isinstance(val, timedelta):
        secs = int(val.total_seconds())
        return secs if secs >= 0 else None
    if isinstance(val, (int, float)) and not isinstance(val, bool):
        secs = int(val)
        return secs if secs >= 0 else None
    return None


def _format_duration(val: Any) -> str | None:
    secs = _seconds_value(val)
    if secs is None:
        return None
    hours, rem = divmod(secs, 3600)
    mins, sec = divmod(rem, 60)
    if hours:
        return f"{hours}h {mins:02d}m {sec:02d}s"
    if mins and sec:
        return f"{mins}m {sec}s"
    if mins:
        return f"{mins}m"
    return f"{sec}s"


def _format_local_ts(raw_date: Any) -> str:
    if isinstance(raw_date, datetime):
        dt = (
            raw_date.astimezone()
            if raw_date.tzinfo
            else raw_date.replace(tzinfo=timezone.utc).astimezone()
        )
        return dt.strftime("%Y-%m-%d %H:%M")
    if (
        isinstance(raw_date, (int, float))
        and not isinstance(raw_date, bool)
        and raw_date > 0
    ):
        try:
            return (
                datetime.fromtimestamp(float(raw_date), tz=timezone.utc)
                .astimezone()
                .strftime("%Y-%m-%d %H:%M")
            )
        except Exception:
            return ""
    return ""


def _format_chat_label(chat: Any) -> str:
    if chat is None:
        return ""
    title = str(getattr(chat, "title", None) or "").strip()
    uname = str(getattr(chat, "username", None) or "").strip().lstrip("@")
    if title and uname:
        return f"{title} (@{uname})"
    return title or (f"@{uname}" if uname else "")


def _format_user_label(user: Any, bot_username: str = "") -> str:
    if user is None:
        return ""
    full_name = str(getattr(user, "full_name", None) or "").strip()
    if not full_name:
        first = str(getattr(user, "first_name", None) or "").strip()
        last = str(getattr(user, "last_name", None) or "").strip()
        full_name = " ".join(p for p in (first, last) if p)
    uname = str(getattr(user, "username", None) or "").strip().lstrip("@")
    is_self_bot = bool(
        uname
        and bot_username
        and uname.casefold() == bot_username.casefold()
    )
    is_bot = bool(getattr(user, "is_bot", False))
    meta_tags: list[str] = []
    if uname:
        meta_tags.append(f"@{uname}")
    if is_self_bot:
        meta_tags.append("this bot")
    elif is_bot:
        meta_tags.append("bot")
    if full_name and meta_tags:
        return f"{full_name} ({', '.join(meta_tags)})"
    if full_name:
        return full_name
    if meta_tags:
        return ", ".join(meta_tags)
    return ""


def _render_prompt_from_parts(
    source_msgs: list[dict[str, Any]], text_prefix: str | None = None
) -> str:
    """Reconstruct a combined prompt string from tracked Telegram message parts."""
    files: list[str] = []
    texts: list[str] = []
    has_user_text = False
    for part in source_msgs:
        part_files = part.get("files")
        if isinstance(part_files, list):
            for rel in part_files:
                if isinstance(rel, str) and rel:
                    files.append(rel)
        rc = str(part.get("reply_context") or "").strip()
        fc = str(part.get("forward_context") or "").strip()
        mc = str(part.get("meta_context") or "").strip()
        txt = str(part.get("text") or "").strip()
        if txt:
            has_user_text = True
        body = "\n".join(p for p in (fc, mc, txt) if p)
        if rc and body:
            texts.append(f"{rc}\n\n{body}")
        elif rc:
            texts.append(rc)
        elif body:
            texts.append(body)
    combined = _join_prompt_parts(texts).strip()
    if text_prefix is not None:
        return f"{text_prefix}{combined}" if combined else ""
    if files:
        rel_lines = "\n".join(f"- {rel}" for rel in files)
        file_note = f"[User uploaded file(s) saved in workspace:\n{rel_lines}]"
        if has_user_text:
            return f"{file_note}\n\n{combined}"
        if combined:
            return f"{combined}\n\n{file_note}\n\nPlease inspect the uploaded file(s) and respond."
        return f"{file_note}\n\nPlease inspect the uploaded file(s) and respond."
    return combined


def _edit_source_msgs(
    source_msgs: list[dict[str, Any]], msg_id: int, new_text: str
) -> bool:
    """Update text in place for the matching originating message ID."""
    updated = False
    for part in source_msgs:
        if part.get("msg_id") == msg_id:
            part["text"] = new_text
            updated = True
    return updated


@dataclass
class QueueItem:
    kind: str  # "prompt" | "new" | "compact"
    thread_id: int
    text: str = ""
    steered: bool = False
    resume_count: int = 0
    resumed: bool = False
    quota_auto_resume: bool = False
    quota_retry_count: int = 0
    raw_prompt: str | None = None
    source_msgs: list[dict[str, Any]] = field(default_factory=list)
    text_prefix: str | None = None
    waited_in_queue: bool = False


def _queue_item_to_dict(item: QueueItem) -> dict[str, Any]:
    """Serialize a QueueItem for SQLite persistence."""
    return {
        "kind": item.kind,
        "text": item.text,
        "steered": item.steered,
        "resume_count": item.resume_count,
        "resumed": item.resumed,
        "quota_auto_resume": item.quota_auto_resume,
        "quota_retry_count": item.quota_retry_count,
        "raw_prompt": item.raw_prompt,
        "source_msgs": [dict(m) for m in item.source_msgs],
        "text_prefix": item.text_prefix,
    }


def _queue_item_from_dict(
    thread_id: int, raw: dict[str, Any], *, waited_in_queue: bool = False
) -> QueueItem | None:
    """Deserialize a QueueItem from SQLite storage."""
    kind = str(raw.get("kind") or "prompt")
    if kind not in {"prompt", "new", "compact"}:
        return None
    raw_msgs = raw.get("source_msgs")
    source_msgs = (
        [
            dict(m)
            for m in raw_msgs
            if isinstance(m, dict)
            and isinstance(m.get("msg_id"), int)
            and not isinstance(m.get("msg_id"), bool)
        ]
        if isinstance(raw_msgs, list)
        else []
    )
    prefix = raw.get("text_prefix")
    return QueueItem(
        kind=kind,
        thread_id=thread_id,
        text=str(raw.get("text") or ""),
        steered=bool(raw.get("steered")),
        resume_count=int(raw.get("resume_count") or 0),
        resumed=bool(raw.get("resumed")),
        quota_auto_resume=bool(raw.get("quota_auto_resume")),
        quota_retry_count=int(raw.get("quota_retry_count") or 0),
        raw_prompt=raw.get("raw_prompt"),
        source_msgs=source_msgs,
        text_prefix=str(prefix) if isinstance(prefix, str) else None,
        waited_in_queue=waited_in_queue,
    )


class TopicQueue:
    """Per-topic async queue supporting safe prefix draining of prompt items."""

    def __init__(self) -> None:
        self._items: deque[QueueItem] = deque()
        self._nonempty = asyncio.Event()

    async def put(self, item: QueueItem) -> None:
        self._items.append(item)
        self._nonempty.set()

    async def get(self) -> QueueItem:
        while not self._items:
            await self._nonempty.wait()
        item = self._items.popleft()
        if not self._items:
            self._nonempty.clear()
        return item

    async def put_before_compact(self, item: QueueItem) -> None:
        """Insert a steered prompt ahead of queued control commands like `/compact`."""
        items = list(self._items)
        insert_at = 0
        while insert_at < len(items) and items[insert_at].kind == "prompt":
            insert_at += 1
        items.insert(insert_at, item)
        self._items = deque(items)
        self._nonempty.set()

    def has_kind(self, kind: str) -> bool:
        return any(item.kind == kind for item in self._items)

    def edit_message(self, msg_id: int, new_text: str) -> bool:
        """Update a queued prompt item in place when one of its messages is edited."""
        for item in self._items:
            if item.kind != "prompt" or not item.source_msgs:
                continue
            if _edit_source_msgs(item.source_msgs, msg_id, new_text):
                rendered = _render_prompt_from_parts(
                    item.source_msgs, text_prefix=item.text_prefix
                )
                if rendered:
                    item.text = rendered
                    if item.raw_prompt is not None:
                        item.raw_prompt = rendered
                return True
        return False

    def drain_leading_prompts(self) -> list[QueueItem]:
        """Pop consecutive leading `prompt` items without skipping control commands."""
        drained: list[QueueItem] = []
        while self._items and self._items[0].kind == "prompt":
            drained.append(self._items.popleft())
        if not self._items:
            self._nonempty.clear()
        return drained

    def snapshot(self) -> list[dict[str, Any]]:
        """Serialize queued items for SQLite crash/restart persistence."""
        return [_queue_item_to_dict(item) for item in self._items]

    def clear(self) -> int:
        count = len(self._items)
        self._items.clear()
        self._nonempty.clear()
        return count

    def qsize(self) -> int:
        return len(self._items)

    def empty(self) -> bool:
        return not self._items


@dataclass
class TopicState:
    thread_id: int
    queue: TopicQueue = field(default_factory=TopicQueue)
    worker_task: asyncio.Task[None] | None = None
    active_run: Any = None
    active_started_at: float | None = None
    turn_busy: bool = False
    active_kind: str | None = None
    steered: bool = False
    pending_cancel: bool = False
    carried_prompts: list[QueueItem] = field(default_factory=list)
    carried_steered: bool | None = None
    pending_outbox_snap: dict[Path, tuple[int, int]] | None = None
    sent_artifacts_this_turn: set[tuple[Path, int]] = field(default_factory=set)


@dataclass
class _PendingBatch:
    thread_id: int
    messages: list[Any] = field(default_factory=list)
    label: str | None = None
    flush_task: asyncio.Task[None] | None = None


class _TurnStatusUpdater:
    """Manages live status message edits and typing indicator for a single turn."""

    _COALESCE_SECONDS = 0.15

    def __init__(self, bridge: AgyBridge, state: TopicState) -> None:
        self._bridge = bridge
        self._state = state
        self._tid = state.thread_id
        self._chat_id = bridge.config.allowed_chat_id
        self.status_msg_id: int | None = None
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
        if len(text) > 3900:
            if "\n" in text:
                head, last_line = text.rsplit("\n", 1)
                if last_line.startswith("→ "):
                    footer = f"\n{last_line}"
                    budget = 3900 - len(footer)
                    if budget >= 200:
                        text = f"{cls._clean_truncate(head, budget)}{footer}"
                    else:
                        text = cls._clean_truncate(text, 3900)
                else:
                    text = cls._clean_truncate(text, 3900)
            else:
                text = cls._clean_truncate(text, 3900)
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
                try:
                    sent = await send_message_safe(
                        self._bridge.app.bot,
                        self._chat_id,
                        self._tid,
                        rendered,
                        parse_mode="HTML",
                        retry_on_flood=False,
                    )
                except Exception as exc:
                    LOGGER.warning("Failed sending initial status message: %s", exc)
                    return
                if sent is not None:
                    self.status_msg_id = sent.message_id
                    self._bridge.store.note_message_id(self._tid, self.status_msg_id)
                    self._bridge.store.set_active_turn_status_msg_id(
                        self._tid, self.status_msg_id
                    )
                    self._last_edit_at = time.monotonic()
                    self._last_status_text = display
                    self._trace_event(
                        "status_sent",
                        msg_id=self.status_msg_id,
                        reason="initial",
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

    async def reset_below_mid_turn(self, status_text: str = "⏳ Working...") -> None:
        async with self._lock:
            self._desired = None
            self._urgent.clear()
            self._dirty.clear()
            self._cancel_typing_task()
            old_id = self.status_msg_id
            self.status_msg_id = None
            if old_id is not None:
                await self._bridge._retire_old_status_message(old_id)
            self._bridge.store.set_active_turn_status_msg_id(self._tid, None)
            if not self._state.turn_busy or remaining_retry_wait(self._chat_id) > 0:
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


class AgyBridge:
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
        self._quota_buffer_seconds: float = QUOTA_RESUME_BUFFER_SECONDS
        self._questions = QuestionStore()
        self._pending_topic_notes: dict[int, list[str]] = {}
        self._known_polls: dict[str, tuple[int, str, list[str]]] = {}
        self.bot_username = ""
        self._stop_event = asyncio.Event()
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
            simulate_quota_hold_fn=self._simulate_quota_hold,
            message_exists_fn=self._message_exists_in_telegram,
        )
        self._register_handlers()

    def _register_handlers(self) -> None:
        for name, handler in (
            ("stop", self._on_cmd_stop),
            ("resume", self._on_cmd_resume),
            ("new", self._on_cmd_new),
            ("compact", self._on_cmd_compact),
            ("status", self._on_cmd_status),
            ("files", self._on_cmd_files),
            ("usage", self._on_cmd_usage),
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
                "user (bridge command)",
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
        ws = self.workspaces.ensure_workspace(tid, label=label)
        self.store.upsert_topic(tid, ws, label=label, overwrite_label=overwrite_label)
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
            default_lbl = "General" if tid == GENERAL_THREAD_ID else f"Topic {tid}"
            if authoritative or not existing_lbl or existing_lbl == default_lbl:
                self.store.update_label(tid, clean)
        else:
            self._ensure_topic_provisioned(
                tid, label=clean, overwrite_label=authoritative
            )

    def _record_sent_artifact(
        self, thread_id: int, file_path: Path, mtime_ns: int
    ) -> None:
        state = self.topics.get(thread_id)
        if state and state.turn_busy:
            state.sent_artifacts_this_turn.add((file_path, mtime_ns))

    async def _select_default_model(self) -> tuple[dict[str, Any], str | None]:
        try:
            usage = await self.runner.get_usage()
        except Exception as exc:
            LOGGER.warning(
                "Failed checking /usage for model selection: %s",
                format_exception_text(exc),
            )
            return self.config.preset_spec(self.config.default_preset), None
        return select_default_model_from_usage(self.config, usage)

    async def _ensure_topic_model(
        self, thread_id: int, announce_fallback: bool = True
    ) -> dict[str, Any]:
        existing = self.store.get_topic_model(thread_id)
        if existing is not None:
            return existing
        spec, reason = await self._select_default_model()
        self.store.set_topic_model(thread_id, spec)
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

    @staticmethod
    def _extract_topic_label_info(message: Any) -> tuple[str | None, bool]:
        """Return (label, is_authoritative). Reply-to topic root names are fallback-only."""
        if message is None:
            return None, False
        for container in (
            getattr(message, "forum_topic_created", None),
            getattr(message, "forum_topic_edited", None),
        ):
            name = getattr(container, "name", None)
            if isinstance(name, str) and name.strip():
                return name.strip(), True
        fallback = getattr(
            getattr(message, "reply_to_message", None), "forum_topic_created", None
        )
        name = getattr(fallback, "name", None)
        if isinstance(name, str) and name.strip():
            return name.strip(), False
        return None, False

    @classmethod
    def _extract_topic_label(cls, message: Any) -> str | None:
        return cls._extract_topic_label_info(message)[0]

    @staticmethod
    def _format_media_meta(
        msg: Any, kind: str, obj: Any, *, thumb_only: bool = False
    ) -> str | None:
        """Build concise visible metadata string for an uploaded media item, or None."""
        spoiler = bool(getattr(msg, "has_media_spoiler", False))
        if kind == "document":
            parts: list[str] = []
            mime = str(getattr(obj, "mime_type", None) or "").strip()
            if mime:
                parts.append(mime)
            if spoiler:
                parts.append("spoiler")
            return ", ".join(parts) if parts else None

        if kind == "photo":
            parts = ["photo"]
            w = getattr(obj, "width", None)
            h = getattr(obj, "height", None)
            if isinstance(w, int) and isinstance(h, int) and w > 0 and h > 0:
                parts.append(f"{w}x{h}")
            if spoiler:
                parts.append("spoiler")
            return ", ".join(parts)

        if kind == "audio":
            performer = str(getattr(obj, "performer", None) or "").strip()
            title = str(getattr(obj, "title", None) or "").strip()
            dur = _format_duration(getattr(obj, "duration", None))
            mime = str(getattr(obj, "mime_type", None) or "").strip()
            if performer and title:
                label = f"{performer} - {title}"
            else:
                label = title or performer
            parts = [f"audio: {label}" if label else "audio"]
            if dur:
                parts.append(dur)
            if mime:
                parts.append(mime)
            return ", ".join(parts)

        if kind == "voice":
            parts = ["voice"]
            dur = _format_duration(getattr(obj, "duration", None))
            mime = str(getattr(obj, "mime_type", None) or "").strip()
            if dur:
                parts.append(dur)
            if mime:
                parts.append(mime)
            return ", ".join(parts)

        if kind in ("video", "animation"):
            parts = [kind]
            dur = _format_duration(getattr(obj, "duration", None))
            w = getattr(obj, "width", None)
            h = getattr(obj, "height", None)
            if dur:
                parts.append(dur)
            if isinstance(w, int) and isinstance(h, int) and w > 0 and h > 0:
                parts.append(f"{w}x{h}")
            if kind == "video":
                start_ts = _format_duration(getattr(obj, "start_timestamp", None))
                if start_ts:
                    parts.append(f"start {start_ts}")
            if spoiler:
                parts.append("spoiler")
            return ", ".join(parts)

        if kind == "video_note":
            parts = ["video note"]
            dur = _format_duration(getattr(obj, "duration", None))
            length = getattr(obj, "length", None)
            if dur:
                parts.append(dur)
            if isinstance(length, int) and length > 0:
                parts.append(f"{length}x{length}")
            return ", ".join(parts)

        if kind == "sticker":
            is_anim = bool(getattr(obj, "is_animated", False))
            is_vid = bool(getattr(obj, "is_video", False))
            prefix = (
                "animated sticker"
                if is_anim
                else ("video sticker" if is_vid else "sticker")
            )
            if thumb_only:
                prefix = f"{prefix} thumbnail"
            parts = [prefix]
            emoji = str(getattr(obj, "emoji", None) or "").strip()
            set_name = str(getattr(obj, "set_name", None) or "").strip()
            stype = str(getattr(obj, "type", None) or "").strip().lower()
            if emoji:
                parts.append(f"emoji: {emoji}")
            if set_name:
                parts.append(f"set: {set_name}")
            if stype and stype != "regular":
                parts.append(stype)
            return ", ".join(parts)

        return None

    @classmethod
    def _describe_message_media(cls, msg: Any) -> str | None:
        spoiler = bool(getattr(msg, "has_media_spoiler", False))
        doc = getattr(msg, "document", None)
        if doc is not None:
            fname = str(getattr(doc, "file_name", None) or "").strip()
            mime = str(getattr(doc, "mime_type", None) or "").strip()
            parts: list[str] = [f"document: {fname}" if fname else "document"]
            if mime:
                parts.append(mime)
            if spoiler:
                parts.append("spoiler")
            return f"[{', '.join(parts)}]"

        photos = getattr(msg, "photo", None)
        if photos:
            best = max(photos, key=lambda p: getattr(p, "file_size", None) or 0)
            parts = ["photo"]
            w = getattr(best, "width", None)
            h = getattr(best, "height", None)
            if isinstance(w, int) and isinstance(h, int) and w > 0 and h > 0:
                parts.append(f"{w}x{h}")
            if spoiler:
                parts.append("spoiler")
            return f"[{', '.join(parts)}]"

        audio = getattr(msg, "audio", None)
        if audio is not None:
            performer = str(getattr(audio, "performer", None) or "").strip()
            title = str(getattr(audio, "title", None) or "").strip()
            fname = str(getattr(audio, "file_name", None) or "").strip()
            label = (
                f"{performer} - {title}"
                if (performer and title)
                else (title or performer or fname)
            )
            parts = [f"audio: {label}" if label else "audio"]
            dur = _format_duration(getattr(audio, "duration", None))
            if dur:
                parts.append(dur)
            return f"[{', '.join(parts)}]"

        voice = getattr(msg, "voice", None)
        if voice is not None:
            dur = _format_duration(getattr(voice, "duration", None))
            return f"[voice message, {dur}]" if dur else "[voice message]"

        for kind in ("video", "animation"):
            obj = getattr(msg, kind, None)
            if obj is not None:
                fname = str(getattr(obj, "file_name", None) or "").strip()
                parts = [f"{kind}: {fname}" if fname else kind]
                dur = _format_duration(getattr(obj, "duration", None))
                w = getattr(obj, "width", None)
                h = getattr(obj, "height", None)
                if dur:
                    parts.append(dur)
                if isinstance(w, int) and isinstance(h, int) and w > 0 and h > 0:
                    parts.append(f"{w}x{h}")
                if spoiler:
                    parts.append("spoiler")
                return f"[{', '.join(parts)}]"

        vnote = getattr(msg, "video_note", None)
        if vnote is not None:
            parts = ["video note"]
            dur = _format_duration(getattr(vnote, "duration", None))
            length = getattr(vnote, "length", None)
            if dur:
                parts.append(dur)
            if isinstance(length, int) and length > 0:
                parts.append(f"{length}x{length}")
            return f"[{', '.join(parts)}]"

        sticker = getattr(msg, "sticker", None)
        if sticker is not None:
            is_anim = bool(getattr(sticker, "is_animated", False))
            is_vid = bool(getattr(sticker, "is_video", False))
            kind_lbl = (
                "animated sticker"
                if is_anim
                else ("video sticker" if is_vid else "sticker")
            )
            emoji = str(getattr(sticker, "emoji", None) or "").strip()
            set_name = str(getattr(sticker, "set_name", None) or "").strip()
            parts = [f"{kind_lbl}: {emoji}" if emoji else kind_lbl]
            if set_name:
                parts.append(f"set: {set_name}")
            return f"[{', '.join(parts)}]"

        return None

    @classmethod
    def _describe_non_file_content(cls, msg: Any) -> str | None:
        """Describe non-file Telegram message structures (location, poll, checklist, etc.)."""
        if msg is None:
            return None
        lines: list[str] = []

        venue = getattr(msg, "venue", None)
        if venue is not None:
            vtitle = str(getattr(venue, "title", None) or "").strip()
            vaddr = str(getattr(venue, "address", None) or "").strip()
            vloc = getattr(venue, "location", None) or getattr(msg, "location", None)
            vparts: list[str] = []
            if vtitle:
                vparts.append(vtitle)
            if vaddr:
                vparts.append(vaddr)
            lat = getattr(vloc, "latitude", None)
            lon = getattr(vloc, "longitude", None)
            if isinstance(lat, (int, float)) and isinstance(lon, (int, float)):
                vparts.append(f"coords: {lat:.6f}, {lon:.6f}")
            gpid = str(getattr(venue, "google_place_id", None) or "").strip()
            fsid = str(getattr(venue, "foursquare_id", None) or "").strip()
            if gpid:
                vparts.append(f"google_place_id: {gpid}")
            elif fsid:
                vparts.append(f"foursquare_id: {fsid}")
            body = " — ".join(vparts[:2])
            if len(vparts) > 2:
                body = f"{body} ({'; '.join(vparts[2:])})" if body else "; ".join(vparts[2:])
            lines.append(f"[Venue: {body}]" if body else "[Venue]")
        else:
            loc = getattr(msg, "location", None)
            if loc is not None:
                lat = getattr(loc, "latitude", None)
                lon = getattr(loc, "longitude", None)
                coords = (
                    f"{lat:.6f}, {lon:.6f}"
                    if isinstance(lat, (int, float)) and isinstance(lon, (int, float))
                    else "unknown coordinates"
                )
                live_str = _format_duration(getattr(loc, "live_period", None))
                header = "Live location" if live_str else "Location"
                meta_parts: list[str] = []
                if live_str:
                    meta_parts.append(f"for {live_str}")
                acc = getattr(loc, "horizontal_accuracy", None)
                if isinstance(acc, (int, float)) and not isinstance(acc, bool):
                    meta_parts.append(f"accuracy ~{acc:g}m")
                hdg = getattr(loc, "heading", None)
                if isinstance(hdg, int) and not isinstance(hdg, bool):
                    meta_parts.append(f"heading {hdg}°")
                rad = getattr(loc, "proximity_alert_radius", None)
                if isinstance(rad, int) and not isinstance(rad, bool):
                    meta_parts.append(f"alert {rad}m")
                suffix = f" ({', '.join(meta_parts)})" if meta_parts else ""
                lines.append(f"[{header}: {coords}{suffix}]")

        contact = getattr(msg, "contact", None)
        if contact is not None:
            first = str(getattr(contact, "first_name", None) or "").strip()
            last = str(getattr(contact, "last_name", None) or "").strip()
            cname = " ".join(p for p in (first, last) if p)
            phone = str(getattr(contact, "phone_number", None) or "").strip()
            cparts: list[str] = []
            if cname:
                cparts.append(cname)
            if phone:
                cparts.append(phone)
            uid = getattr(contact, "user_id", None)
            if isinstance(uid, int) and not isinstance(uid, bool):
                cparts.append(f"user_id={uid}")
            vcard = str(getattr(contact, "vcard", None) or "").strip()
            if vcard:
                compact_vc = "; ".join(ln.strip() for ln in vcard.splitlines() if ln.strip())
                if len(compact_vc) > 300:
                    compact_vc = compact_vc[:299].rstrip() + "…"
                cparts.append(f"vcard: {compact_vc}")
            lines.append(f"[Contact: {', '.join(cparts)}]" if cparts else "[Contact]")

        poll = getattr(msg, "poll", None)
        if poll is not None:
            ptype = "Quiz" if str(getattr(poll, "type", "") or "").lower() == "quiz" else "Poll"
            flags: list[str] = []
            if getattr(poll, "is_closed", False):
                flags.append("closed")
            if getattr(poll, "is_anonymous", True) is False:
                flags.append("non-anonymous")
            if getattr(poll, "allows_multiple_answers", False):
                flags.append("multiple answers")
            question = render_message_entities(
                str(getattr(poll, "question", None) or ""),
                getattr(poll, "question_entities", None),
            ).strip()
            flag_str = f" ({', '.join(flags)})" if flags else ""
            poll_lines = [f"[{ptype}{flag_str}: {question}" if question else f"[{ptype}{flag_str}:"]
            pdesc = render_message_entities(
                str(getattr(poll, "description", None) or ""),
                getattr(poll, "description_entities", None),
            ).strip()
            if pdesc:
                poll_lines.append(pdesc)
            correct_ids: set[int] = set()
            cids = getattr(poll, "correct_option_ids", None)
            if cids is not None:
                for citem in cids:
                    if isinstance(citem, int) and not isinstance(citem, bool):
                        correct_ids.add(citem)
            else:
                cid = getattr(poll, "correct_option_id", None)
                if isinstance(cid, int) and not isinstance(cid, bool):
                    correct_ids.add(cid)
            for idx, opt in enumerate(getattr(poll, "options", None) or (), start=1):
                otext = render_message_entities(
                    str(getattr(opt, "text", None) or ""),
                    getattr(opt, "text_entities", None),
                ).strip()
                votes = getattr(opt, "voter_count", None)
                mark = " ✓" if (idx - 1) in correct_ids else ""
                vstr = (
                    f" ({votes} vote{'s' if votes != 1 else ''})"
                    if isinstance(votes, int) and not isinstance(votes, bool) and votes > 0
                    else ""
                )
                poll_lines.append(f"  {idx}. {otext}{mark}{vstr}")
            exp = render_message_entities(
                str(getattr(poll, "explanation", None) or ""),
                getattr(poll, "explanation_entities", None),
            ).strip()
            if exp:
                poll_lines.append(f"  Explanation: {exp}")
            poll_lines[-1] = poll_lines[-1] + "]"
            lines.append("\n".join(poll_lines))

        cl = getattr(msg, "checklist", None)
        if cl is not None:
            cl_title = render_message_entities(
                str(getattr(cl, "title", None) or ""),
                getattr(cl, "title_entities", None),
            ).strip()
            cl_lines = [f"[Checklist: {cl_title}" if cl_title else "[Checklist:"]
            for t in (getattr(cl, "tasks", None) or ()):
                done = any(
                    getattr(t, attr, None) is not None
                    for attr in ("completion_date", "completed_by_user", "completed_by_chat")
                )
                tid = getattr(t, "id", None)
                ttext = render_message_entities(
                    str(getattr(t, "text", None) or ""),
                    getattr(t, "text_entities", None),
                ).strip()
                id_tag = f"(#{tid}) " if isinstance(tid, int) and not isinstance(tid, bool) else ""
                cl_lines.append(f"  - [{'x' if done else ' '}] {id_tag}{ttext}")
            cl_lines[-1] = cl_lines[-1] + "]"
            lines.append("\n".join(cl_lines))

        cl_done = getattr(msg, "checklist_tasks_done", None)
        if cl_done is not None:
            cm = getattr(cl_done, "checklist_message", None)
            cm_id = getattr(cm, "message_id", None)
            task_map: dict[int, str] = {}
            cm_cl = getattr(cm, "checklist", None)
            for t in (getattr(cm_cl, "tasks", None) or ()):
                tid = getattr(t, "id", None)
                if isinstance(tid, int):
                    task_map[tid] = str(getattr(t, "text", None) or "").strip()
            def _fmt_task_ids(ids: Any) -> str:
                out_t: list[str] = []
                for tid in (ids or ()):
                    label = task_map.get(tid, "")
                    out_t.append(f'#{tid} ("{label}")' if label else f"#{tid}")
                return ", ".join(out_t)
            done_str = _fmt_task_ids(getattr(cl_done, "marked_as_done_task_ids", None))
            undone_str = _fmt_task_ids(getattr(cl_done, "marked_as_not_done_task_ids", None))
            cl_hdr = f"checklist #{cm_id}" if isinstance(cm_id, int) else "checklist"
            ev_parts: list[str] = []
            if done_str:
                ev_parts.append(f"marked done: {done_str}")
            if undone_str:
                ev_parts.append(f"marked not done: {undone_str}")
            lines.append(
                f"[Checklist update on {cl_hdr}: {'; '.join(ev_parts)}]"
                if ev_parts
                else f"[Checklist update on {cl_hdr}]"
            )

        cl_added = getattr(msg, "checklist_tasks_added", None)
        if cl_added is not None:
            cm = getattr(cl_added, "checklist_message", None)
            cm_id = getattr(cm, "message_id", None)
            added = [
                str(getattr(t, "text", None) or "").strip()
                for t in (getattr(cl_added, "tasks", None) or ())
                if str(getattr(t, "text", None) or "").strip()
            ]
            cl_hdr = f"checklist #{cm_id}" if isinstance(cm_id, int) else "checklist"
            if added:
                lines.append(f"[Checklist tasks added to {cl_hdr}: {', '.join(added)}]")
            else:
                lines.append(f"[Checklist tasks added to {cl_hdr}]")

        for pattr, pverb in (("poll_option_added", "added to"), ("poll_option_deleted", "removed from")):
            p_ev = getattr(msg, pattr, None)
            if p_ev is not None:
                pm = getattr(p_ev, "poll_message", None)
                pm_id = getattr(pm, "message_id", None)
                otext = render_message_entities(
                    str(getattr(p_ev, "option_text", None) or ""),
                    getattr(p_ev, "option_text_entities", None),
                ).strip()
                phdr = f"poll #{pm_id}" if isinstance(pm_id, int) else "poll"
                lines.append(
                    f'[Poll option {pverb} {phdr}: "{otext}"]'
                    if otext
                    else f"[Poll option {pverb} {phdr}]"
                )

        dice = getattr(msg, "dice", None)
        if dice is not None:
            emoji = str(getattr(dice, "emoji", None) or "🎲").strip()
            val = getattr(dice, "value", None)
            lines.append(
                f"[Dice: {emoji} rolled {val}]" if val is not None else f"[Dice: {emoji}]"
            )

        story = getattr(msg, "story", None)
        if story is not None:
            chat_lbl = _format_chat_label(getattr(story, "chat", None))
            sid = getattr(story, "id", None)
            sparts: list[str] = []
            if chat_lbl:
                sparts.append(f"from {chat_lbl}")
            if isinstance(sid, int) and not isinstance(sid, bool):
                sparts.append(f"story #{sid}")
            lines.append(
                f"[Telegram story ({', '.join(sparts)})]" if sparts else "[Telegram story]"
            )

        game = getattr(msg, "game", None)
        if game is not None:
            gtitle = str(getattr(game, "title", None) or "").strip()
            gdesc = str(getattr(game, "description", None) or "").strip()
            gtext = render_message_entities(
                str(getattr(game, "text", None) or ""),
                getattr(game, "text_entities", None),
            ).strip()
            gbody = " — ".join(p for p in (gtitle, gdesc) if p)
            if gtext:
                gbody = f"{gbody}\n{gtext}" if gbody else gtext
            lines.append(f"[Game: {gbody}]" if gbody else "[Game]")

        inv = getattr(msg, "invoice", None)
        if inv is not None:
            ititle = str(getattr(inv, "title", None) or "").strip()
            idesc = str(getattr(inv, "description", None) or "").strip()
            curr = str(getattr(inv, "currency", None) or "").strip()
            amt = getattr(inv, "total_amount", None)
            amt_str = f"{amt} {curr}, smallest units" if amt is not None and curr else curr
            iparts = [p for p in (ititle, idesc) if p]
            base = " — ".join(iparts)
            if amt_str:
                base = f"{base} ({amt_str})" if base else amt_str
            lines.append(f"[Invoice: {base}]" if base else "[Invoice]")

        paid = getattr(msg, "paid_media", None)
        if paid is not None:
            stars = getattr(paid, "star_count", None)
            items_cnt = len(getattr(paid, "paid_media", None) or ())
            pparts: list[str] = []
            if items_cnt:
                pparts.append(f"{items_cnt} item(s)")
            if isinstance(stars, int) and not isinstance(stars, bool):
                pparts.append(f"{stars} Stars")
            lines.append(f"[Paid media: {', '.join(pparts)}]" if pparts else "[Paid media]")

        wad = getattr(msg, "web_app_data", None)
        if wad is not None:
            btn_txt = str(getattr(wad, "button_text", None) or "").strip()
            wdata = str(getattr(wad, "data", None) or "").strip()
            hdr = f'from "{btn_txt}"' if btn_txt else ""
            if len(wdata) > 500:
                wdata = wdata[:499].rstrip() + "…"
            lines.append(
                f"[Web App data {hdr}: {wdata}]".replace("  ", " ")
                if wdata
                else f"[Web App action {hdr}]".strip()
            )

        pinned = getattr(msg, "pinned_message", None)
        if pinned is not None:
            pmid = getattr(pinned, "message_id", None)
            id_str = f"#{pmid}" if isinstance(pmid, int) and not isinstance(pmid, bool) else ""
            ptxt = extract_message_text(pinned)
            pcontent = cls._describe_message_content(pinned)
            pbody = "\n".join(p for p in (pcontent, ptxt) if p).strip()
            if len(pbody) > 1000:
                pbody = pbody[:999].rstrip() + "…"
            if pbody:
                lines.append(
                    f"[User pinned message {id_str}: {pbody}]".replace("  ", " ")
                )
            else:
                lines.append(
                    f"[User pinned message {id_str}]".strip().replace(" ]", "]")
                )

        return "\n".join(lines) if lines else None

    @classmethod
    def _describe_message_content(cls, msg: Any) -> str | None:
        """Describe both downloadable media and non-file content on a message/external reply."""
        parts = [
            p
            for p in (
                cls._describe_message_media(msg),
                cls._describe_non_file_content(msg),
            )
            if p
        ]
        return "\n".join(parts) if parts else None

    @staticmethod
    def _describe_inline_keyboard(msg: Any) -> str | None:
        rm = getattr(msg, "reply_markup", None)
        rows = getattr(rm, "inline_keyboard", None)
        if not rows:
            return None
        btns: list[str] = []
        for row in rows:
            for btn in (row or ()):
                btxt = str(getattr(btn, "text", None) or "").strip()
                burl = str(
                    getattr(btn, "url", None)
                    or getattr(getattr(btn, "web_app", None), "url", None)
                    or ""
                ).strip()
                if not btxt and not burl:
                    continue
                if btxt and burl:
                    btns.append(f"[{btxt}]({burl})")
                elif btxt:
                    btns.append(f"[{btxt}]")
                else:
                    btns.append(burl)
                if len(btns) >= 12:
                    break
            if len(btns) >= 12:
                break
        return f"[Inline buttons: {', '.join(btns)}]" if btns else None

    def _format_extra_message_context(
        self, msg: Any, rendered_text: str = ""
    ) -> str | None:
        """Collect subtle per-message metadata lines (via_bot, sender_chat, links, non-file content)."""
        if msg is None:
            return None
        lines: list[str] = []

        via_bot = getattr(msg, "via_bot", None)
        if via_bot is not None:
            vlabel = _format_user_label(via_bot, self.bot_username) or "bot"
            lines.append(f"[Sent via inline bot {vlabel}]")

        if getattr(msg, "forward_origin", None) is None:
            schat = getattr(msg, "sender_chat", None)
            sig = str(getattr(msg, "author_signature", None) or "").strip()
            if schat is not None:
                clabel = _format_chat_label(schat) or "chat"
                note = f"[Sent on behalf of {clabel}"
                if sig:
                    note += f", signed by {sig}"
                lines.append(note + "]")
            elif sig:
                lines.append(f"[Author signature: {sig}]")

        lpo = getattr(msg, "link_preview_options", None)
        lpo_url = str(getattr(lpo, "url", None) or "").strip()
        if lpo_url and lpo_url not in (rendered_text or ""):
            lines.append(f"[Link preview URL: {lpo_url}]")

        non_file = self._describe_non_file_content(msg)
        if non_file:
            lines.append(non_file)

        if getattr(msg, "forward_origin", None) is not None:
            kb = self._describe_inline_keyboard(msg)
            if kb:
                lines.append(kb)

        return "\n".join(lines) if lines else None

    @classmethod
    def _extract_genuine_reply(cls, msg: Any) -> Any | None:
        """Return reply_to_message unless it is Telegram's automatic forum topic root."""
        reply_msg = getattr(msg, "reply_to_message", None)
        if reply_msg is None:
            return None
        if getattr(reply_msg, "forum_topic_created", None) is not None:
            return None
        thread_id = getattr(msg, "message_thread_id", None)
        reply_mid = getattr(reply_msg, "message_id", None)
        if (
            isinstance(thread_id, int)
            and isinstance(reply_mid, int)
            and reply_mid == thread_id
            and not extract_message_text(reply_msg)
            and cls._describe_message_content(reply_msg) is None
        ):
            return None
        return reply_msg

    def _describe_message_origin(self, origin: Any) -> str | None:
        """Describe a Telegram `MessageOrigin` object cleanly for agent context."""
        if origin is None:
            return None

        origin_type = str(getattr(origin, "type", "") or "").strip().lower()
        source_desc = ""

        if origin_type == "user" or getattr(origin, "sender_user", None) is not None:
            source_desc = (
                _format_user_label(getattr(origin, "sender_user", None), self.bot_username)
                or "unknown user"
            )
        elif (
            origin_type == "hidden_user"
            or getattr(origin, "sender_user_name", None) is not None
        ):
            hidden_name = str(getattr(origin, "sender_user_name", None) or "").strip()
            source_desc = hidden_name or "hidden user"
        elif origin_type == "chat" or getattr(origin, "sender_chat", None) is not None:
            chat = getattr(origin, "sender_chat", None)
            sig = str(getattr(origin, "author_signature", None) or "").strip()
            source_desc = _format_chat_label(chat) or "chat"
            if sig:
                source_desc += f", by {sig}"
        elif origin_type == "channel" or getattr(origin, "chat", None) is not None:
            chat = getattr(origin, "chat", None)
            chat_lbl = _format_chat_label(chat)
            mid = getattr(origin, "message_id", None)
            sig = str(getattr(origin, "author_signature", None) or "").strip()
            base = f"channel {chat_lbl}" if chat_lbl else "channel"
            if isinstance(mid, int) and not isinstance(mid, bool):
                base += f" #{mid}"
            if sig:
                base += f", by {sig}"
            source_desc = base
        else:
            source_desc = origin_type or "unknown source"

        date_str = _format_local_ts(getattr(origin, "date", None))
        if date_str:
            return f"{source_desc}, originally sent {date_str}"
        return source_desc

    def _describe_forward_origin(self, msg: Any) -> str | None:
        """Describe Telegram `forward_origin` metadata cleanly for agent context."""
        return self._describe_message_origin(getattr(msg, "forward_origin", None))

    def _format_forward_context(self, msg: Any) -> str | None:
        desc = self._describe_forward_origin(msg)
        if not desc:
            return None
        return f"[Forwarded from {desc}]"

    def _format_reply_context(self, msg: Any) -> str | None:
        """Format replied-to / external / story message provenance and content for the agent prompt."""
        reply_msg = self._extract_genuine_reply(msg)
        quote_text = extract_quote_text(msg)

        if reply_msg is None:
            ext = getattr(msg, "external_reply", None)
            if ext is not None:
                origin_desc = self._describe_message_origin(getattr(ext, "origin", None))
                ext_chat_lbl = _format_chat_label(getattr(ext, "chat", None))
                ext_mid = getattr(ext, "message_id", None)
                ext_mid_tag = (
                    f"#{ext_mid}"
                    if isinstance(ext_mid, int) and not isinstance(ext_mid, bool)
                    else ""
                )
                header_parts: list[str] = []
                if origin_desc:
                    header_parts.append(origin_desc)
                    if ext_chat_lbl and ext_chat_lbl not in origin_desc:
                        header_parts.append(f"in {ext_chat_lbl}")
                    if ext_mid_tag and ext_mid_tag not in origin_desc:
                        header_parts.append(ext_mid_tag)
                else:
                    if ext_chat_lbl:
                        header_parts.append(ext_chat_lbl)
                    if ext_mid_tag:
                        header_parts.append(ext_mid_tag)
                source_header = " ".join(header_parts) if header_parts else "external source"

                detail_lines: list[str] = []
                ext_content = self._describe_message_content(ext)
                if ext_content:
                    detail_lines.append(ext_content)
                ext_lpo_url = str(
                    getattr(getattr(ext, "link_preview_options", None), "url", None) or ""
                ).strip()
                if (
                    ext_lpo_url
                    and ext_lpo_url not in quote_text
                    and (not ext_content or ext_lpo_url not in ext_content)
                ):
                    detail_lines.append(f"[Link preview URL: {ext_lpo_url}]")
                details = "\n".join(detail_lines)

                if quote_text and details:
                    return (
                        f"[User is replying to an external message from {source_header} — quoted excerpt:\n"
                        f'"{quote_text}"\n'
                        f"{details}]"
                    )
                if quote_text:
                    return (
                        f"[User is replying to an external message from {source_header} — quoted excerpt:\n"
                        f'"{quote_text}"]'
                    )
                if details:
                    return f"[User is replying to an external message from {source_header}:\n{details}]"
                return f"[User is replying to an external message from {source_header}]"

            reply_story = getattr(msg, "reply_to_story", None)
            if reply_story is not None:
                schat = _format_chat_label(getattr(reply_story, "chat", None))
                sid = getattr(reply_story, "id", None)
                sparts: list[str] = []
                if schat:
                    sparts.append(f"from {schat}")
                if isinstance(sid, int) and not isinstance(sid, bool):
                    sparts.append(f"story #{sid}")
                suffix = f" ({', '.join(sparts)})" if sparts else ""
                if quote_text:
                    return (
                        f"[User is replying to a Telegram story{suffix} — quoted excerpt:\n"
                        f'"{quote_text}"]'
                    )
                return f"[User is replying to a Telegram story{suffix}]"

            if quote_text:
                return f'[User is replying with quoted excerpt:\n"{quote_text}"]'
            return None

        reply_mid = getattr(reply_msg, "message_id", None)
        ref = (
            self.store.get_message_ref(reply_mid)
            if isinstance(reply_mid, int)
            else None
        )
        reply_text = extract_message_text(reply_msg)
        content_desc = self._describe_message_content(reply_msg)
        kb_desc = self._describe_inline_keyboard(reply_msg)
        lpo_url = str(
            getattr(getattr(reply_msg, "link_preview_options", None), "url", None) or ""
        ).strip()
        content_parts: list[str] = []
        if content_desc:
            content_parts.append(content_desc)
        if reply_text:
            content_parts.append(reply_text)
        if lpo_url and lpo_url not in reply_text and (not content_desc or lpo_url not in content_desc):
            content_parts.append(f"[Link preview URL: {lpo_url}]")
        if kb_desc:
            content_parts.append(kb_desc)

        if content_parts:
            content = "\n".join(content_parts)
        elif ref and ref.get("preview"):
            content = str(ref["preview"])
        else:
            content = "(message content unavailable)"

        first_tok = reply_text.split(None, 1)[0] if reply_text else ""
        is_slash_cmd = bool(first_tok.startswith("/") and first_tok.count("/") == 1)
        id_tag = f"#{reply_mid}" if isinstance(reply_mid, int) else "unknown id"
        if ref is not None:
            sender = str(ref.get("sender") or "")
            if sender == "bot (bridge)":
                sender_label = (
                    f"a bridge message ({id_tag}, not previously seen by you)"
                )
                unseen = True
            elif sender == "user (bridge command)" or (
                sender == "user" and is_slash_cmd
            ):
                sender_label = (
                    f"their own command handled by the bridge ({id_tag}, not previously seen by you)"
                )
                unseen = True
            elif sender == "bot (ipc)":
                sender_label = f"a bot/IPC notification message ({id_tag})"
                unseen = True
            elif sender == "bot":
                sender_label = f"your earlier message ({id_tag})"
                unseen = False
            else:
                sender_label = f"their earlier message ({id_tag})"
                unseen = False
        else:
            from_user = getattr(reply_msg, "from_user", None)
            if getattr(from_user, "is_bot", False):
                sender_label = f"a bot/bridge message ({id_tag})"
                unseen = True
            elif is_slash_cmd:
                sender_label = (
                    f"a command message ({id_tag}, not previously seen by you)"
                )
                unseen = True
            elif from_user is not None:
                sender_label = f"their earlier message ({id_tag})"
                unseen = False
            else:
                sender_label = f"an earlier message ({id_tag})"
                unseen = True

        max_chars = 4096 if unseen else 2000
        if len(content) > max_chars:
            display_content = content[: max_chars - 1].rstrip() + "…"
        else:
            display_content = content

        meta_suffix = ""
        reply_fwd_desc = self._describe_forward_origin(reply_msg)
        if reply_fwd_desc:
            meta_suffix += f" — forwarded from {reply_fwd_desc}"
        elif getattr(reply_msg, "sender_chat", None) is not None:
            clbl = _format_chat_label(getattr(reply_msg, "sender_chat", None))
            if clbl:
                meta_suffix += f" — posted on behalf of {clbl}"

        via_bot = getattr(reply_msg, "via_bot", None)
        if via_bot is not None:
            vlabel = _format_user_label(via_bot, self.bot_username)
            if vlabel:
                meta_suffix += f" — via {vlabel}"

        subtargets: list[str] = []
        rt_task_id = getattr(msg, "reply_to_checklist_task_id", None)
        if isinstance(rt_task_id, int) and not isinstance(rt_task_id, bool):
            t_lbl = ""
            for t in (getattr(getattr(reply_msg, "checklist", None), "tasks", None) or ()):
                if getattr(t, "id", None) == rt_task_id:
                    t_lbl = str(getattr(t, "text", None) or "").strip()
                    break
            subtargets.append(
                f'checklist task #{rt_task_id} ("{t_lbl}")'
                if t_lbl
                else f"checklist task #{rt_task_id}"
            )
        rt_poll_opt_id = getattr(msg, "reply_to_poll_option_id", None)
        if isinstance(rt_poll_opt_id, str) and rt_poll_opt_id.strip():
            o_lbl = ""
            for opt in (getattr(getattr(reply_msg, "poll", None), "options", None) or ()):
                if getattr(opt, "persistent_id", None) == rt_poll_opt_id:
                    o_lbl = str(getattr(opt, "text", None) or "").strip()
                    break
            subtargets.append(
                f'poll option "{o_lbl}"' if o_lbl else f"poll option {rt_poll_opt_id}"
            )
        if subtargets:
            meta_suffix += f" — targeting {', '.join(subtargets)}"

        if quote_text and quote_text != display_content:
            return (
                f"[User is replying to {sender_label}{meta_suffix} — quoted excerpt:\n"
                f'"{quote_text}"\n'
                f"Full message:\n"
                f"{display_content}]"
            )
        return f"[User is replying to {sender_label}{meta_suffix}:\n{display_content}]"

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
            record_retry_after(self.config.allowed_chat_id, exc.retry_after)
            self.trace.log(
                "status",
                "status_retired",
                msg_id=old_msg_id,
                action="retry_after",
                retry_after=exc.retry_after,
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
        except Exception:
            pass

    async def _send_plain(
        self,
        thread_id: int,
        text: str,
        *,
        disable_notification: bool = False,
        sender: str = "bot (bridge)",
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
        sender: str = "bot (bridge)",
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
        await self._deliver_pending_startup_notice()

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
        await self._stop_event.wait()

    async def stop(self) -> None:
        self._stop_event.set()
        self._cancel_all_batches()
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
        self.store.close()
        self.trace.close()

    def _sync_topic_queue(self, state: TopicState) -> None:
        """Persist in-memory follow-up queue unless shutting down or quota-held."""
        if (
            self._stop_event.is_set()
            or self.store.get_quota_hold(state.thread_id) is not None
        ):
            return
        items: list[dict[str, Any]] = [
            _queue_item_to_dict(c) for c in state.carried_prompts if c.text
        ]
        items.extend(state.queue.snapshot())
        self.store.set_topic_queue(state.thread_id, items)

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
                    "bot (bridge)",
                    preview_txt,
                    kind="text",
                    full_text=preview_txt,
                    edited=True,
                )
        except Exception:
            pass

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
        self.trace.log(
            "bridge",
            "quota_hold_entered",
            tid=tid,
            reset_in_s=round(max(0.0, reset_at - time.time()), 1),
            auto_resume=auto_resume,
            retry_count=retry_count,
            had_work=had_work,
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
                    if isinstance(notice_id, int):
                        updated_hold = self.store.get_quota_hold(thread_id) or {
                            **hold,
                            "reset_at": next_reset,
                            "auto_resume": True,
                        }
                        try:
                            await edit_message_safe(
                                self.app.bot,
                                self.config.allowed_chat_id,
                                notice_id,
                                self._format_quota_hold_html(
                                    updated_hold, len(queued_raw)
                                ),
                                parse_mode="HTML",
                                reply_markup=self._quota_hold_markup(thread_id, True),
                            )
                        except Exception:
                            pass
                    self.trace.log(
                        "bridge",
                        "quota_hold_rearmed",
                        tid=thread_id,
                        retry_count=next_retry_cnt,
                        reset_in_s=round(max(0.0, next_reset - time.time()), 1),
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
            self.trace.log(
                "bridge",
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
        self.trace.log(
            "bridge",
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
            auto_resume=False,
            retry_count=0,
        )
        hold = self.store.get_quota_hold(tid)
        if hold is None:
            raise RuntimeError("Failed storing simulated quota hold")
        return {
            "thread_id": tid,
            "reset_at": hold["reset_at"],
            "notice_msg_id": hold["notice_msg_id"],
        }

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
                    self.trace.log(
                        "bridge",
                        "auto_resume_exhausted",
                        tid=tid,
                        attempts=attempts,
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
                self.trace.log(
                    "bridge",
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

    async def _deliver_pending_startup_notice(self) -> None:
        raw = self.store.get_meta("pending_startup_notice")
        if not raw:
            return
        self.store.delete_meta("pending_startup_notice")
        try:
            info = json.loads(raw)
        except json.JSONDecodeError:
            return
        thread_id = self.workspaces.normalize_thread_id(info.get("thread_id"))
        kind = info.get("kind", "restart")
        msg = (
            "✅ Reboot complete — bridge reconnected and ready."
            if kind == "reboot"
            else "✅ Bridge restarted and reconnected."
        )
        try:
            await self._send_plain(thread_id, msg)
        except TelegramError as exc:
            LOGGER.warning("Failed to deliver startup notice: %s", exc)

    # --- Telegram Handlers ---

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
            elif kind == "compact":
                existing = list(self.store.list_topic_queues().get(tid, ()))
                if any(item.get("kind") == "compact" for item in existing):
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
                await self._send_plain(
                    tid,
                    "🗜 /compact is already queued after the current turn.",
                    disable_notification=True,
                )
                return
        busy_or_queued = state.turn_busy or not state.queue.empty()
        self.trace.log(
            "bridge",
            "control_enqueued",
            tid=tid,
            kind=kind,
            busy=state.turn_busy,
            active_kind=state.active_kind,
            action="queued" if busy_or_queued else "immediate",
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

        if data.startswith("qr:"):
            parts = data.split(":", 2)
            if len(parts) != 3 or not parts[2].lstrip("-").isdigit():
                await cq.answer("Invalid quota action.")
                return
            action = parts[1]
            tid = self.workspaces.normalize_thread_id(int(parts[2]))
            hold = self.store.get_quota_hold(tid)
            if action in ("schedule", "unschedule", "arm", "disarm"):
                if hold is None:
                    await cq.answer("Quota hold is no longer active.")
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
                return

            if action == "now":
                await cq.answer("Use /resume to resume immediately.")
                return

            if action == "cancel":
                await cq.answer(
                    "Removed — use /stop all to cancel a hold and clear queued messages."
                )
                return

            await cq.answer("Unknown quota action.")
            return

        if data.startswith("resend:"):
            resolved = self.store.resolve_file_token(data[len("resend:") :])
            if resolved is None:
                await cq.answer("File link expired.")
                return
            tid, rel_path = resolved
            ws = self.workspaces.workspace_for_thread(tid)
            target = (ws / "outbox" / rel_path).resolve()
            outbox_root = (ws / "outbox").resolve()
            if not target.is_file() or outbox_root not in target.parents:
                await cq.answer("File no longer exists.")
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
            except Exception as exc:
                await cq.answer(f"Failed: {format_exception_text(exc)}")
            return

        if data.startswith(("setmodel:", "setmodel_idx:")):
            parts = data.split(":", 2)
            if len(parts) != 3 or not parts[1].lstrip("-").isdigit():
                await cq.answer("Invalid model selection.")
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
                    return
                preset_key = keys[idx]
            if preset_key not in self.config.model_presets:
                await cq.answer("Unknown preset.")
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
            return

        if data.startswith("aq:"):
            parts = data.split(":")
            if len(parts) != 4 or not parts[2].isdigit() or not parts[3].isdigit():
                await cq.answer("Invalid option.")
                return
            token = parts[1]
            q_idx = int(parts[2])
            opt_idx = int(parts[3])
            pq = self._questions.get(token)
            if pq is None:
                await cq.answer("This question is no longer active.")
                return
            if not (0 <= q_idx < len(pq.questions)):
                await cq.answer("Invalid question.")
                return
            q = pq.questions[q_idx]
            if not (0 <= opt_idx < len(q["options"])):
                await cq.answer("Invalid option.")
                return

            if len(pq.questions) == 1 and not q.get("is_multi_select"):
                pq.selections[0] = [opt_idx]
                await self._complete_question(cq, pq)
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
            return

        if data.startswith("aq_sub:"):
            token = data[len("aq_sub:") :]
            pq = self._questions.get(token)
            if pq is None:
                await cq.answer("This question is no longer active.")
                return
            if not all(pq.selections.get(i) for i in range(len(pq.questions))):
                await cq.answer("Please select an option for each question first.")
                return
            await self._complete_question(cq, pq, toast="Submitted!")
            return

        await cq.answer()

    async def _on_message(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self._check_auth(update) or not update.message:
            return
        msg = update.message
        thread_id = self.workspaces.normalize_thread_id(msg.message_thread_id)
        if isinstance(getattr(msg, "message_id", None), int):
            self.store.note_message_id(thread_id, msg.message_id)
        topic_label, label_auth = self._extract_topic_label_info(msg)
        if topic_label:
            self._apply_topic_label(thread_id, topic_label, authoritative=label_auth)

        if msg.forum_topic_created is not None:
            self._ensure_topic_provisioned(
                thread_id, label=topic_label, overwrite_label=True
            )
            if self.store.get_topic_model(thread_id) is None:
                spec, reason = await self._select_default_model()
                self.store.set_topic_model(thread_id, spec)
                note = (
                    f"🆕 Topic <b>{html.escape(topic_label or f'Topic {thread_id}')}</b> ready.\n"
                    f"🧠 Model: <b>{html.escape(spec['label'])}</b>"
                )
                if reason:
                    note += f"\n<i>({html.escape(reason)})</i>"
                note += "\n\nTap below or use <code>/model</code> to switch:"
                await self._send_html(
                    thread_id,
                    note,
                    reply_markup=self._model_picker_markup(thread_id),
                )

        service_notes: list[str] = []
        if getattr(msg, "forum_topic_edited", None) is not None:
            edited_topic = msg.forum_topic_edited
            edited_name = str(getattr(edited_topic, "name", None) or "").strip()
            if edited_name:
                service_notes.append(f'[Topic was renamed to "{edited_name}"]')
            else:
                service_notes.append("[Topic icon was updated]")
        if getattr(msg, "forum_topic_closed", None) is not None:
            service_notes.append("[Topic was closed]")
        if getattr(msg, "forum_topic_reopened", None) is not None:
            service_notes.append("[Topic was reopened]")
        if getattr(msg, "general_forum_topic_hidden", None) is not None:
            service_notes.append("[General topic was hidden]")
        if getattr(msg, "general_forum_topic_unhidden", None) is not None:
            service_notes.append("[General topic was unhidden]")
        if service_notes:
            self._ensure_topic_provisioned(
                thread_id, label=topic_label, overwrite_label=label_auth
            )
            note_text = " ".join(service_notes)
            if isinstance(getattr(msg, "message_id", None), int):
                svc_meta = extract_message_metadata(msg)
                self.store.record_message(
                    msg.message_id,
                    thread_id,
                    "user",
                    note_text,
                    kind="service",
                    full_text=note_text,
                    sent_at=svc_meta["sent_at"],
                )
            self.trace.log(
                "bridge",
                "topic_service_event",
                tid=thread_id,
                msg_id=getattr(msg, "message_id", None),
                notes=service_notes,
            )
            q_notes = self._pending_topic_notes.setdefault(thread_id, [])
            for snote in service_notes:
                if snote not in q_notes:
                    q_notes.append(snote)
            if len(q_notes) > 5:
                del q_notes[:-5]

        has_media = any(
            getattr(msg, k, None)
            for k in (
                "document",
                "photo",
                "voice",
                "audio",
                "video",
                "video_note",
                "animation",
                "sticker",
            )
        )
        text = extract_message_text(msg)
        non_file_desc = self._describe_non_file_content(msg)
        has_ext_or_story = (
            getattr(msg, "external_reply", None) is not None
            or getattr(msg, "reply_to_story", None) is not None
        )
        if not text and not has_media and not non_file_desc and not has_ext_or_story:
            return

        poll = getattr(msg, "poll", None)
        if poll is not None and getattr(poll, "id", None) is not None:
            pid = str(poll.id)
            qtxt = render_message_entities(
                str(getattr(poll, "question", None) or ""),
                getattr(poll, "question_entities", None),
            ).strip()
            opts = [
                render_message_entities(
                    str(getattr(o, "text", None) or ""),
                    getattr(o, "text_entities", None),
                ).strip()
                for o in (getattr(poll, "options", None) or ())
            ]
            self._known_polls[pid] = (thread_id, qtxt, opts)
            if len(self._known_polls) > 200:
                self._known_polls.pop(next(iter(self._known_polls)), None)

        meta = extract_message_metadata(msg)
        genuine_reply = self._extract_genuine_reply(msg)
        reply_to_id = getattr(genuine_reply, "message_id", None)
        if not isinstance(reply_to_id, int) or isinstance(reply_to_id, bool):
            reply_to_id = None
        if text:
            rec_preview = text
        elif non_file_desc:
            rec_preview = non_file_desc
        elif meta["filename"]:
            rec_preview = f"[{meta['kind']}: {meta['filename']}]"
        elif meta["kind"] != "text":
            rec_preview = f"[{meta['kind']}]"
        else:
            rec_preview = "[media]"
        rec_full_text = text or non_file_desc or None
        self.store.record_message(
            msg.message_id,
            thread_id,
            "user",
            rec_preview,
            kind=meta["kind"],
            filename=meta["filename"],
            full_text=rec_full_text,
            media_group_id=meta["media_group_id"],
            reply_to_message_id=reply_to_id,
            sent_at=meta["sent_at"],
        )
        trace_extra: dict[str, Any] = {}
        if meta["kind"] != "text":
            trace_extra["kind"] = meta["kind"]
        if getattr(msg, "forward_origin", None) is not None:
            trace_extra["forwarded"] = True
        if getattr(msg, "external_reply", None) is not None:
            trace_extra["external_reply"] = True
        self.trace.log(
            "bridge",
            "user_message_received",
            tid=thread_id,
            msg_id=msg.message_id,
            reply_to_msg_id=reply_to_id,
            chars=len(text),
            has_media=has_media,
            preview=preview_text(rec_preview, 100),
            **trace_extra,
        )
        batch_label = topic_label if label_auth else None
        if msg.media_group_id:
            await self._buffer_message(
                ("media", (thread_id, str(msg.media_group_id))),
                thread_id,
                msg,
                self.config.media_group_delay,
                label=batch_label,
            )
            return
        if self.config.message_burst_delay > 0:
            await self._buffer_message(
                ("text", thread_id),
                thread_id,
                msg,
                self.config.message_burst_delay,
                label=batch_label,
            )
            return
        await self._enqueue_user_messages(thread_id, [msg], label=batch_label)

    async def _on_edited_message(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        if not self._check_auth(update) or not update.edited_message:
            return
        msg = update.edited_message
        thread_id = self.workspaces.normalize_thread_id(msg.message_thread_id)
        topic_label, label_auth = self._extract_topic_label_info(msg)
        self._ensure_topic_provisioned(
            thread_id, label=topic_label, overwrite_label=label_auth
        )
        orig_text = extract_message_text(msg)
        edit_meta = extract_message_metadata(msg)
        lpo_url = str(
            getattr(getattr(msg, "link_preview_options", None), "url", None) or ""
        ).strip()
        non_file_edit = self._describe_non_file_content(msg)
        is_non_file_only = False

        if not orig_text:
            # Live-location updates arrive frequently as textless location edits; record silently.
            if getattr(msg, "location", None) is not None and getattr(msg, "venue", None) is None:
                loc_desc = non_file_edit or "[Location updated]"
                self.store.record_message(
                    msg.message_id,
                    thread_id,
                    "user",
                    loc_desc,
                    kind=edit_meta["kind"],
                    filename=edit_meta["filename"],
                    full_text=loc_desc,
                    media_group_id=edit_meta["media_group_id"],
                    sent_at=edit_meta["sent_at"],
                    edited=True,
                    edited_at=edit_meta["edited_at"],
                )
                for buf in list(self._batches.values()):
                    if buf.thread_id != thread_id:
                        continue
                    for idx, queued_msg in enumerate(buf.messages):
                        if getattr(queued_msg, "message_id", None) == msg.message_id:
                            buf.messages[idx] = msg
                            break
                self.trace.log(
                    "bridge",
                    "user_message_edited",
                    tid=thread_id,
                    msg_id=msg.message_id,
                    action="live_location_updated",
                )
                return
            if not non_file_edit:
                return
            new_text = non_file_edit
            is_non_file_only = True
        else:
            new_text = orig_text
            if lpo_url and lpo_url not in new_text:
                new_text = f"{new_text}\n[Link preview URL: {lpo_url}]"

        def _record_edit() -> None:
            self.store.record_message(
                msg.message_id,
                thread_id,
                "user",
                new_text,
                kind=edit_meta["kind"],
                filename=edit_meta["filename"],
                full_text=new_text,
                media_group_id=edit_meta["media_group_id"],
                sent_at=edit_meta["sent_at"],
                edited=True,
                edited_at=edit_meta["edited_at"],
            )

        for buf in list(self._batches.values()):
            if buf.thread_id != thread_id:
                continue
            for idx, queued_msg in enumerate(buf.messages):
                if getattr(queued_msg, "message_id", None) == msg.message_id:
                    buf.messages[idx] = msg
                    _record_edit()
                    self.trace.log(
                        "bridge",
                        "user_message_edited",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_batch",
                        preview=preview_text(new_text, 100),
                    )
                    return

        hold = self.store.get_quota_hold(thread_id)
        if hold is not None:
            queued = list(self.store.list_topic_queues().get(thread_id, ()))
            for qdict in queued:
                if qdict.get("kind") != "prompt" or not isinstance(
                    qdict.get("source_msgs"), list
                ):
                    continue
                if _edit_source_msgs(qdict["source_msgs"], msg.message_id, new_text):
                    q_prefix = (
                        str(qdict["text_prefix"])
                        if isinstance(qdict.get("text_prefix"), str)
                        else None
                    )
                    rendered = _render_prompt_from_parts(
                        qdict["source_msgs"], text_prefix=q_prefix
                    )
                    if rendered:
                        qdict["text"] = rendered
                        if qdict.get("raw_prompt") is not None:
                            qdict["raw_prompt"] = rendered
                    self.store.set_topic_queue(thread_id, queued)
                    _record_edit()
                    self.trace.log(
                        "bridge",
                        "user_message_edited",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_quota_queue",
                        preview=preview_text(new_text, 100),
                    )
                    await self._send_plain(
                        thread_id,
                        "✏️ Updated queued message in place.",
                        disable_notification=True,
                    )
                    return

            if (
                hold["kind"] == "prompt"
                and not hold.get("had_work")
                and hold.get("source_msgs")
            ):
                hold_msgs = [dict(m) for m in hold["source_msgs"]]
                if _edit_source_msgs(hold_msgs, msg.message_id, new_text):
                    h_prefix = (
                        str(hold["text_prefix"])
                        if isinstance(hold.get("text_prefix"), str)
                        else None
                    )
                    rendered = _render_prompt_from_parts(
                        hold_msgs, text_prefix=h_prefix
                    )
                    self.store.update_quota_hold_prompt(
                        thread_id,
                        prompt=rendered or new_text,
                        source_msgs=hold_msgs,
                        text_prefix=h_prefix,
                    )
                    _record_edit()
                    self.trace.log(
                        "bridge",
                        "user_message_edited",
                        tid=thread_id,
                        msg_id=msg.message_id,
                        chars=len(new_text),
                        action="updated_in_quota_hold",
                        preview=preview_text(new_text, 100),
                    )
                    await self._send_plain(
                        thread_id,
                        "✏️ Updated held message in place.",
                        disable_notification=True,
                    )
                    return

        state = self.topics.get(thread_id)
        if state is not None:
            updated_in_queue = False
            for citem in state.carried_prompts:
                if citem.source_msgs and _edit_source_msgs(
                    citem.source_msgs, msg.message_id, new_text
                ):
                    rendered = _render_prompt_from_parts(
                        citem.source_msgs, text_prefix=citem.text_prefix
                    )
                    if rendered:
                        citem.text = rendered
                        if citem.raw_prompt is not None:
                            citem.raw_prompt = rendered
                    updated_in_queue = True
                    break
            if not updated_in_queue:
                updated_in_queue = state.queue.edit_message(msg.message_id, new_text)
            if updated_in_queue:
                self._sync_topic_queue(state)
                _record_edit()
                self.trace.log(
                    "bridge",
                    "user_message_edited",
                    tid=thread_id,
                    msg_id=msg.message_id,
                    chars=len(new_text),
                    action="updated_in_queue",
                    preview=preview_text(new_text, 100),
                )
                await self._send_plain(
                    thread_id,
                    "✏️ Updated queued message in place.",
                    disable_notification=True,
                )
                return

        prev_ref = self.store.get_message_ref(msg.message_id)
        _record_edit()
        edit_ts = _format_local_ts(getattr(msg, "edit_date", None))
        edit_part = f", edited {edit_ts}" if edit_ts else ""
        if prev_ref and prev_ref.get("preview"):
            text_prefix = (
                f'[User edited their previous message (#{msg.message_id}{edit_part}, previously: "{prev_ref["preview"]}")]\n\n'
                f"Updated message:\n"
            )
        else:
            text_prefix = (
                f"[User edited an earlier message (#{msg.message_id}{edit_part})]\n\n"
                f"Updated message:\n"
            )
        edit_entry: dict[str, Any] = {
            "msg_id": msg.message_id,
            "text": new_text if is_non_file_only else orig_text,
        }
        if (rc := self._format_reply_context(msg)):
            edit_entry["reply_context"] = rc
        if (fc := self._format_forward_context(msg)):
            edit_entry["forward_context"] = fc
        if not is_non_file_only and (
            mc := self._format_extra_message_context(msg, orig_text)
        ):
            edit_entry["meta_context"] = mc
        source_msgs = [edit_entry]
        prompt = _render_prompt_from_parts(source_msgs, text_prefix=text_prefix)
        self.trace.log(
            "bridge",
            "user_message_edited",
            tid=thread_id,
            msg_id=msg.message_id,
            chars=len(new_text),
            action="forwarded",
            preview=preview_text(new_text, 100),
        )
        if self._questions.has_for_topic(thread_id):
            await self._dismiss_topic_question(
                thread_id, note="Answered via edited message"
            )
        await self._enqueue_prompt(
            thread_id, prompt, source_msgs=source_msgs, text_prefix=text_prefix
        )

    @staticmethod
    def _reaction_key(reaction: Any) -> str | None:
        emoji = getattr(reaction, "emoji", None)
        if isinstance(emoji, str) and emoji:
            return emoji
        custom_id = getattr(reaction, "custom_emoji_id", None)
        if isinstance(custom_id, str) and custom_id:
            return f"custom:{custom_id}"
        return None

    async def _on_message_reaction(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        self._record_update_id(update)
        mr = update.message_reaction
        if mr is None:
            return
        user_id = mr.user.id if mr.user else None
        chat_id = mr.chat.id if mr.chat else None
        if user_id != self.config.allowed_user_id or chat_id != self.config.allowed_chat_id:
            LOGGER.warning(
                "Unauthorized reaction rejected (user_id=%s, chat_id=%s)",
                user_id,
                chat_id,
            )
            return

        old_keys = {k for r in (mr.old_reaction or ()) if (k := self._reaction_key(r))}
        added = [
            k
            for r in (mr.new_reaction or ())
            if (k := self._reaction_key(r)) and k not in old_keys
        ]
        if not added:
            return

        ref = self.store.get_message_ref(mr.message_id)
        if ref is not None:
            thread_id = self.workspaces.normalize_thread_id(ref["thread_id"])
            prompt = f'[User reacted with {" ".join(added)} to {ref["sender"]} message (#{mr.message_id}): "{ref["preview"]}"]'
        else:
            thread_id = GENERAL_THREAD_ID
            prompt = f'[User reacted with {" ".join(added)} to unrecorded message #{mr.message_id} (message content not in bridge log — do not assume which message it was)]'

        self._ensure_topic_provisioned(thread_id)
        await self._enqueue_prompt(thread_id, prompt)

    async def _on_poll_answer(
        self, update: Update, context: ContextTypes.DEFAULT_TYPE
    ) -> None:
        self._record_update_id(update)
        pa = update.poll_answer
        if pa is None:
            return
        user_id = pa.user.id if pa.user else None
        if user_id != self.config.allowed_user_id:
            LOGGER.warning("Unauthorized poll_answer rejected (user_id=%s)", user_id)
            return
        pid = str(getattr(pa, "poll_id", "") or "")
        info = self._known_polls.get(pid)
        if info is not None:
            thread_id, question, opt_texts = info
        else:
            thread_id, question, opt_texts = GENERAL_THREAD_ID, "", []
        q_label = f'"{question}"' if question else f"#{pid}"
        opt_ids = list(getattr(pa, "option_ids", None) or ())
        if opt_ids:
            chosen = [
                opt_texts[i] if 0 <= i < len(opt_texts) else f"option #{i + 1}"
                for i in opt_ids
            ]
            prompt = f"[User voted in poll {q_label}: {', '.join(chosen)}]"
        else:
            prompt = f"[User retracted their vote in poll {q_label}]"
        self._ensure_topic_provisioned(thread_id)
        self.trace.log(
            "bridge",
            "poll_answer_received",
            tid=thread_id,
            poll_id=pid,
            option_ids=opt_ids,
        )
        await self._enqueue_prompt(thread_id, prompt)

    # --- Command Implementations ---

    async def _cmd_resume(self, thread_id: int) -> None:
        hold = self.store.get_quota_hold(thread_id)
        if hold is None:
            await self._send_plain(thread_id, "No active quota hold in this topic.")
            return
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
                    await self._send_plain(
                        thread_id,
                        f"⏸ Cancelled scheduled auto-resume. {queued_cnt} queued message(s) remain held — "
                        "send /resume to run them or /stop all to cancel the hold and discard the queue.",
                    )
                else:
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
                extra = f" (cleared {cleared_q} queued item(s))" if cleared_q else ""
                await self._send_plain(thread_id, f"🛑 Cancelled quota hold{extra}.")
                return

        state = self.topics.get(thread_id)
        if state is None:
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
            extra = f" (cleared {cleared} queued item(s))" if cleared else ""
            await self._send_plain(
                thread_id, f"🛑 Sent interrupt to active run{extra}."
            )
        elif state.turn_busy:
            state.steered = False
            state.pending_cancel = True
            self.store.clear_active_turn(thread_id)
            extra = f" (cleared {cleared} queued item(s))" if cleared else ""
            await self._send_plain(
                thread_id, f"🛑 Stopping active run{extra}."
            )
        else:
            msg = f"Cleared {cleared} queued item(s)." if cleared else "Nothing is running in this topic."
            await self._send_plain(thread_id, msg)

    async def _cmd_status(self, thread_id: int) -> None:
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

        text = format_status_html(
            label=label,
            uptime=read_uptime_str(),
            cpu_pct=psutil.cpu_percent(interval=None),
            load_str=load_str,
            mem_used_gib=vm.used / (1024**3),
            mem_total_gib=vm.total / (1024**3),
            mem_pct=vm.percent,
            busy_seconds=busy_seconds,
            queue_depth=state.queue.qsize() if state else 0,
            active_topics=sum(1 for s in self.topics.values() if s.turn_busy),
            model_label=model_label,
            workspace=ws,
            conv_id=topic_row.get("conversation_id"),
        )
        await self._send_html(thread_id, text)

    async def _cmd_files(self, thread_id: int, arg: str) -> None:
        ws = self._ensure_topic_provisioned(thread_id)
        items = self.workspaces.list_recent_outbox(ws, limit=20)
        if not items:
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
            except Exception as exc:
                await self._send_html(
                    thread_id,
                    f"⚠️ Failed to send <code>{html.escape(selected_rel)}</code>: "
                    f"{html.escape(format_exception_text(exc))}",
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

    async def _cmd_usage(self, thread_id: int, arg: str = "") -> None:
        mode = arg.strip().lower()
        if mode not in ("", "raw"):
            await self._send_html(
                thread_id, "Usage: <code>/usage</code> or <code>/usage raw</code>"
            )
            return
        is_raw = mode == "raw"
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
            LOGGER.warning("Failed to query agy /usage for topic %s: %s", thread_id, err_text)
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
            return

        text = format_usage_html(usage, self.config.low_quota_threshold_percent)
        await _finish(text, parse_mode="HTML")

    async def _cmd_model(self, thread_id: int, arg: str) -> None:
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
                thread_id,
                text,
                reply_markup=self._model_picker_markup(thread_id),
            )
            return

        low = arg.lower()
        if low == "auto":
            spec, reason = await self._select_default_model()
            self.store.set_topic_model(thread_id, spec)
            msg = f"🧠 Topic model set to <b>{html.escape(spec['label'])}</b>"
            if reason:
                msg += f"\n<i>({html.escape(reason)})</i>"
            await self._send_html(thread_id, msg)
            return

        if low == "list":
            try:
                models = await self.runner.list_models()
            except Exception as exc:
                await self._send_plain(
                    thread_id, f"⚠️ Failed to run agy models: {format_exception_text(exc)}"
                )
                return
            lines = ["<b>Available agy models:</b>"] + [
                f"• <code>{html.escape(slug)}</code> — {html.escape(label)}"
                for slug, label in models
            ]
            await self._send_html(thread_id, "\n".join(lines))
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
                return

        try:
            models = await self.runner.list_models()
        except Exception as exc:
            await self._send_plain(
                thread_id, f"⚠️ Failed to query agy models: {format_exception_text(exc)}"
            )
            return

        if "+" in arg:
            left_q, right_q = [part.strip() for part in arg.split("+", 1)]
            planner = resolve_model_label(left_q, models)
            executor = resolve_model_label(right_q, models)
            if not planner or not executor:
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
                await self._send_plain(thread_id, f"Unknown model {arg!r}. Use /model or /model list.")
                return
            spec = {"preset": single[0], "label": single[1], "model": single[0]}

        self.store.set_topic_model(thread_id, spec)
        await self._send_html(
            thread_id,
            f"🧠 Topic model set to <b>{html.escape(spec['label'])}</b>.",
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
        if proc.returncode != 0:
            err = stderr_b.decode("utf-8", errors="replace").strip()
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
        if proc.returncode != 0:
            self.store.delete_meta("pending_startup_notice")
            err = stderr_b.decode("utf-8", errors="replace").strip()
            await self._send_plain(
                thread_id,
                "❌ Passwordless reboot is not configured.\n"
                f"Error: {err or f'exit {proc.returncode}'}\n\n"
                "To enable /reboot, create /etc/sudoers.d/agy-reboot (mode 0440) with:\n"
                "agy ALL=(root) NOPASSWD: /usr/bin/systemctl reboot",
            )
            return
        self._stop_event.set()

    # --- Media Download, Queuing & Execution ---

    def _cancel_batch(self, key: tuple[str, Any]) -> None:
        buf = self._batches.pop(key, None)
        if buf is not None and buf.flush_task is not None and not buf.flush_task.done():
            buf.flush_task.cancel()

    def _cancel_all_batches(self) -> None:
        for buf in list(self._batches.values()):
            if buf.flush_task is not None and not buf.flush_task.done():
                buf.flush_task.cancel()
        self._batches.clear()

    async def _buffer_message(
        self,
        key: tuple[str, Any],
        thread_id: int,
        message: Any,
        delay: float,
        *,
        label: str | None = None,
    ) -> None:
        buf = self._batches.get(key)
        if buf is None:
            buf = _PendingBatch(thread_id=thread_id, label=label)
            self._batches[key] = buf
        elif label and not buf.label:
            buf.label = label
        buf.messages.append(message)
        if buf.flush_task is not None and not buf.flush_task.done():
            buf.flush_task.cancel()

        async def _flush() -> None:
            try:
                await asyncio.sleep(delay)
            except asyncio.CancelledError:
                return
            popped = self._batches.pop(key, None)
            if popped and popped.messages:
                await self._enqueue_user_messages(
                    popped.thread_id, popped.messages, label=popped.label
                )

        buf.flush_task = asyncio.create_task(_flush())

    async def _download_message_media(
        self, workspace: Path, message: Any
    ) -> list[tuple[Path, str | None]]:
        candidates: list[tuple[str, str, str | None]] = []
        doc = getattr(message, "document", None)
        if doc is not None and getattr(doc, "file_id", None):
            candidates.append(
                (
                    doc.file_id,
                    doc.file_name or "document.bin",
                    self._format_media_meta(message, "document", doc),
                )
            )
        photos = getattr(message, "photo", None)
        if photos:
            best = max(photos, key=lambda p: getattr(p, "file_size", None) or 0)
            if getattr(best, "file_id", None):
                uid = getattr(best, "file_unique_id", None) or best.file_id
                candidates.append(
                    (
                        best.file_id,
                        f"photo_{uid}.jpg",
                        self._format_media_meta(message, "photo", best),
                    )
                )
        for attr, default_name in (
            ("voice", "voice.ogg"),
            ("audio", "audio.mp3"),
            ("video", "video.mp4"),
            ("animation", "animation.mp4"),
        ):
            obj = getattr(message, attr, None)
            if obj is not None and getattr(obj, "file_id", None):
                candidates.append(
                    (
                        obj.file_id,
                        getattr(obj, "file_name", None) or default_name,
                        self._format_media_meta(message, attr, obj),
                    )
                )
        vnote = getattr(message, "video_note", None)
        if vnote is not None and getattr(vnote, "file_id", None):
            uid = str(getattr(vnote, "file_unique_id", None) or "clip").strip() or "clip"
            candidates.append(
                (
                    vnote.file_id,
                    f"video_note_{uid}.mp4",
                    self._format_media_meta(message, "video_note", vnote),
                )
            )
        sticker = getattr(message, "sticker", None)
        if sticker is not None:
            is_anim = bool(getattr(sticker, "is_animated", False))
            is_vid = bool(getattr(sticker, "is_video", False))
            uid = str(getattr(sticker, "file_unique_id", None) or "sticker").strip() or "sticker"
            thumb = getattr(sticker, "thumbnail", None)
            thumb_fid = getattr(thumb, "file_id", None) if thumb is not None else None
            if is_anim and thumb_fid:
                candidates.append(
                    (
                        thumb_fid,
                        f"sticker_{uid}_thumb.webp",
                        self._format_media_meta(
                            message, "sticker", sticker, thumb_only=True
                        ),
                    )
                )
            elif getattr(sticker, "file_id", None):
                ext = ".tgs" if is_anim else (".webm" if is_vid else ".webp")
                candidates.append(
                    (
                        sticker.file_id,
                        f"sticker_{uid}{ext}",
                        self._format_media_meta(message, "sticker", sticker),
                    )
                )

        saved: list[tuple[Path, str | None]] = []
        for file_id, fallback_name, media_meta in candidates:
            tg_file = await self.app.bot.get_file(file_id)
            data = bytes(await tg_file.download_as_bytearray())
            remote_name = Path(tg_file.file_path or fallback_name).name
            chosen_name = fallback_name
            if chosen_name.startswith("photo_") and "." in remote_name:
                chosen_name = f"photo_{remote_name}"
            elif not Path(chosen_name).suffix and Path(remote_name).suffix:
                chosen_name = chosen_name + Path(remote_name).suffix
            saved_path = self.workspaces.save_inbox_file(workspace, chosen_name, data)
            saved.append((saved_path, media_meta))
        return saved

    async def _enqueue_user_messages(
        self, thread_id: int, messages: list[Any], label: str | None = None
    ) -> None:
        ws = self._ensure_topic_provisioned(thread_id, label=label)
        parts: list[dict[str, Any]] = []

        for msg in messages:
            txt = extract_message_text(msg)
            msg_files: list[str] = []
            download_failed = False
            try:
                for p, media_meta in await self._download_message_media(ws, msg):
                    rel = f"inbox/{p.name}"
                    msg_files.append(f"{rel} ({media_meta})" if media_meta else rel)
            except Exception as exc:
                download_failed = True
                err_text = format_exception_text(exc)
                LOGGER.exception("Failed downloading media for topic %s: %s", thread_id, err_text)
                await self._send_plain(
                    thread_id, f"⚠️ Failed to download attached file: {err_text}"
                )

            reply_ctx = self._format_reply_context(msg)
            forward_ctx = self._format_forward_context(msg)
            extra_ctx = self._format_extra_message_context(msg, txt)
            if download_failed and not msg_files:
                fallback_media = self._describe_message_media(msg)
                if fallback_media:
                    extra_ctx = (
                        f"{extra_ctx}\n{fallback_media}" if extra_ctx else fallback_media
                    )

            if (
                not txt
                and not msg_files
                and not extra_ctx
                and not reply_ctx
                and not forward_ctx
            ):
                continue
            raw_mid = getattr(msg, "message_id", None)
            entry: dict[str, Any] = {
                "msg_id": raw_mid
                if isinstance(raw_mid, int) and not isinstance(raw_mid, bool)
                else None,
                "text": txt,
            }
            if reply_ctx:
                entry["reply_context"] = reply_ctx
            if forward_ctx:
                entry["forward_context"] = forward_ctx
            if extra_ctx:
                entry["meta_context"] = extra_ctx
            if msg_files:
                entry["files"] = msg_files
            parts.append(entry)

        if not parts:
            return
        pending_notes = self._pending_topic_notes.pop(thread_id, [])
        if pending_notes:
            notes_block = "\n".join(pending_notes)
            prev_mc = str(parts[0].get("meta_context") or "").strip()
            parts[0]["meta_context"] = (
                f"{notes_block}\n{prev_mc}" if prev_mc else notes_block
            )
        prompt = _render_prompt_from_parts(parts)
        if not prompt:
            return
        source_msgs = [p for p in parts if isinstance(p.get("msg_id"), int)]

        if self._questions.has_for_topic(thread_id):
            await self._dismiss_topic_question(thread_id, note="Answered via text reply")

        await self._enqueue_prompt(thread_id, prompt, source_msgs=source_msgs)

    async def _enqueue_prompt(
        self,
        thread_id: int,
        prompt: str,
        *,
        source_msgs: list[dict[str, Any]] | None = None,
        text_prefix: str | None = None,
    ) -> None:
        tracked_msgs = [dict(m) for m in (source_msgs or ())]
        hold = self.store.get_quota_hold(thread_id)
        if hold is not None:
            queued = list(self.store.list_topic_queues().get(thread_id, ()))
            queued.append(
                {
                    "kind": "prompt",
                    "text": prompt,
                    "steered": False,
                    "resume_count": 0,
                    "resumed": False,
                    "quota_auto_resume": False,
                    "quota_retry_count": 0,
                    "raw_prompt": None,
                    "source_msgs": tracked_msgs,
                    "text_prefix": text_prefix,
                }
            )
            self.store.set_topic_queue(thread_id, queued)
            if time.time() >= float(hold["reset_at"]):
                self.trace.log(
                    "bridge",
                    "prompt_enqueued",
                    tid=thread_id,
                    chars=len(prompt),
                    busy=False,
                    active_kind=None,
                    action="released_quota_hold",
                )
                await self._release_quota_hold(thread_id, reason="user_message")
                return
            self.trace.log(
                "bridge",
                "prompt_enqueued",
                tid=thread_id,
                chars=len(prompt),
                busy=False,
                active_kind=None,
                action="queued_quota_hold",
            )
            notice_id = hold.get("notice_msg_id")
            if isinstance(notice_id, int):
                try:
                    await edit_message_safe(
                        self.app.bot,
                        self.config.allowed_chat_id,
                        notice_id,
                        self._format_quota_hold_html(hold, len(queued)),
                        parse_mode="HTML",
                        reply_markup=self._quota_hold_markup(
                            thread_id, bool(hold["auto_resume"])
                        ),
                        retry_on_flood=False,
                    )
                except Exception:
                    pass
            rem_str = self._format_wait_short(
                max(0.0, float(hold["reset_at"]) - time.time())
            )
            tail = (
                "Auto-resume is scheduled."
                if hold["auto_resume"]
                else "Tap Schedule auto-resume above or send /resume when ready."
            )
            await self._send_plain(
                thread_id,
                f"📥 Queued ({len(queued)} message(s) waiting while quota resets in ~{rem_str}). {tail}",
                disable_notification=True,
            )
            return

        state = self._get_topic_state(thread_id)
        if self.config.mid_turn_mode == "send-immediately" and state.turn_busy:
            if state.active_kind == "compact":
                self.trace.log(
                    "bridge",
                    "prompt_enqueued",
                    tid=thread_id,
                    chars=len(prompt),
                    busy=state.turn_busy,
                    active_kind=state.active_kind,
                    action="queued_behind_compact",
                )
                await state.queue.put(
                    QueueItem(
                        kind="prompt",
                        thread_id=thread_id,
                        text=prompt,
                        source_msgs=tracked_msgs,
                        text_prefix=text_prefix,
                        waited_in_queue=True,
                    )
                )
                self._sync_topic_queue(state)
                await self._send_plain(
                    thread_id,
                    "🗜 Compaction in progress — your message is queued and will run right after it finishes.",
                    disable_notification=True,
                )
                return
            if state.queue.has_kind("new"):
                self.trace.log(
                    "bridge",
                    "prompt_enqueued",
                    tid=thread_id,
                    chars=len(prompt),
                    busy=state.turn_busy,
                    active_kind=state.active_kind,
                    action="queued_behind_new",
                )
                await state.queue.put(
                    QueueItem(
                        kind="prompt",
                        thread_id=thread_id,
                        text=prompt,
                        source_msgs=tracked_msgs,
                        text_prefix=text_prefix,
                        waited_in_queue=True,
                    )
                )
                self._sync_topic_queue(state)
                return
            self.trace.log(
                "bridge",
                "prompt_enqueued",
                tid=thread_id,
                chars=len(prompt),
                busy=state.turn_busy,
                active_kind=state.active_kind,
                action="steered",
            )
            state.steered = True
            await state.queue.put_before_compact(
                QueueItem(
                    kind="prompt",
                    thread_id=thread_id,
                    text=prompt,
                    steered=True,
                    source_msgs=tracked_msgs,
                    text_prefix=text_prefix,
                    waited_in_queue=True,
                )
            )
            self._sync_topic_queue(state)
            if state.active_run is not None:
                state.active_run.cancel()
            else:
                state.pending_cancel = True
            return

        waited = state.turn_busy or not state.queue.empty()
        self.trace.log(
            "bridge",
            "prompt_enqueued",
            tid=thread_id,
            chars=len(prompt),
            busy=state.turn_busy,
            active_kind=state.active_kind,
            action="queued",
        )
        await state.queue.put(
            QueueItem(
                kind="prompt",
                thread_id=thread_id,
                text=prompt,
                source_msgs=tracked_msgs,
                text_prefix=text_prefix,
                waited_in_queue=waited,
            )
        )
        self._sync_topic_queue(state)

    async def _deliver_final_message(
        self,
        thread_id: int,
        status_msg_id: int | None,
        text: str,
        *,
        preview: str | None = None,
        parse_mode: str | None = "HTML",
        reply_markup: InlineKeyboardMarkup | None = None,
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
            )
        self.trace.log(
            "bridge",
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
        self, thread_id: int, artifacts: list[Path]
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
                    ),
                )
            except Exception as exc:
                err_text = format_exception_text(exc)
                LOGGER.warning("Failed sending artifact %s: %s", artifact, err_text)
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
                        tid, status_msg_id, pre_html, preview=pre_chunk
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
                    self._record_sent_message(sent_pre, tid, "bot", pre_chunk)

        q_markup = question_markup(pq)
        self._questions.register(pq)
        pq.message_id = await self._deliver_final_message(
            tid,
            None,
            q_html,
            reply_markup=q_markup,
        )
        if status_msg_id is not None:
            await self._retire_old_status_message(status_msg_id)
        await self._dispatch_outbox_artifacts(tid, new_artifacts)

    async def _topic_worker(self, state: TopicState) -> None:
        while True:
            try:
                item = await state.queue.get()
            except asyncio.CancelledError:
                break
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
                    self.store.clear_conversation_id(state.thread_id)
                    await self._send_html(
                        state.thread_id,
                        "✨ Started a fresh conversation for this topic. Workspace files and <code>MEMORY.md</code> were preserved.",
                    )
                elif item.kind == "compact":
                    conv_id = (self.store.get_topic(state.thread_id) or {}).get("conversation_id")
                    if not conv_id:
                        self._sync_topic_queue(state)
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
                                self.trace.log(
                                    "bridge",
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
                    quota_auto_resume = any(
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
                        state.thread_id, f"⚠️ Internal bridge error: {err_text}"
                    )
                except Exception:
                    pass
            finally:
                state.turn_busy = False
                state.active_kind = None
                state.active_run = None
                state.active_started_at = None
                state.pending_cancel = False
                state.sent_artifacts_this_turn.clear()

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
        quota_auto_resume: bool = False,
        quota_retry_count: int = 0,
        source_msgs: list[dict[str, Any]] | None = None,
        text_prefix: str | None = None,
    ) -> None:
        tid = state.thread_id
        state.sent_artifacts_this_turn.clear()
        state.steered = False
        state.pending_cancel = False
        state.turn_busy = True
        state.active_kind = turn_kind
        state.active_started_at = time.monotonic()

        updater = _TurnStatusUpdater(self, state)
        before_snap: dict[Path, tuple[int, int]] = {}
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

                async def _on_mid_turn_text(text: str) -> None:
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
                    self.trace.log(
                        "bridge",
                        "mid_turn_send",
                        tid=tid,
                        msg_ids=sent_ids,
                        chars=len(text),
                        chunks=len(chunks),
                        preview=preview_text(text, 100),
                    )
                    await updater.reset_below_mid_turn("⏳ Working...")

                self.trace.log(
                    "bridge",
                    "turn_start",
                    tid=tid,
                    kind=turn_kind,
                    sid=conv_id,
                    steered=steered,
                    model=(model_spec or {}).get("preset") or (model_spec or {}).get("model"),
                    prompt_len=len(effective_prompt),
                )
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
            finally:
                state.turn_busy = False
                state.active_kind = None
                state.active_run = None
                state.pending_cancel = False
                await updater.stop()

            if self._stop_event.is_set():
                keep_active_turn = True
                return

            status_msg_id = updater.status_msg_id
            self.trace.log(
                "bridge",
                "turn_end",
                tid=tid,
                kind=turn_kind,
                sid=result.conversation_id,
                status=result.status,
                cancelled=result.cancelled,
                steered=state.steered,
                dispatched=getattr(result, "dispatched", True),
                final_len=len(result.final_text or ""),
                mid_turn_count=getattr(result, "delivered_mid_turn_count", 0),
                has_questions=bool(result.pending_questions),
                error=result.error,
            )
            if result.conversation_id and result.conversation_id != conv_id:
                self.store.set_conversation_id(tid, result.conversation_id)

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

            new_artifacts = (
                self.workspaces.diff_outbox(
                    ws, before_snap, exclude_sent=state.sent_artifacts_this_turn
                )
                if dispatch_outbox and not result.cancelled
                else []
            )

            if not result.cancelled and result.pending_questions:
                await self._deliver_question_turn(tid, status_msg_id, result, new_artifacts)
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
                reply_raw = f"❌ agy failed ({result.status}):\n{result.error}"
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
            )

            for extra_chunk in chunks[1:]:
                sent_extra = await send_message_safe(
                    self.app.bot,
                    self.config.allowed_chat_id,
                    tid,
                    markdown_to_telegram_html(extra_chunk),
                    parse_mode="HTML",
                )
                self._record_sent_message(sent_extra, tid, "bot", extra_chunk)

            await self._dispatch_outbox_artifacts(tid, new_artifacts)
        except asyncio.CancelledError:
            keep_active_turn = True
            raise
        finally:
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
