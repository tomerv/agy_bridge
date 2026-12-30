"""Topic queue, turn state, quota message detection, and prompt rendering helpers."""

from __future__ import annotations

import asyncio
import html
import re
from collections import deque
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

MAX_AUTO_RESUME_ATTEMPTS = 3
DEFAULT_QUOTA_AUTO_RESUME = True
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
_HTML_TAG_RE = re.compile(r"<[^>]+>")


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
    quota_auto_resume: bool = DEFAULT_QUOTA_AUTO_RESUME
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
        quota_auto_resume=bool(raw.get("quota_auto_resume", DEFAULT_QUOTA_AUTO_RESUME)),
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
    worker_active: bool = False
    active_kind: str | None = None
    steered: bool = False
    pending_cancel: bool = False
    carried_prompts: list[QueueItem] = field(default_factory=list)
    carried_steered: bool | None = None
    pending_outbox_snap: dict[Path, tuple[int, int]] | None = None
    sent_artifacts_this_turn: set[tuple[Path, int]] = field(default_factory=set)
    ipc_msg_ids_this_turn: list[int] = field(default_factory=list)
    active_source_msg_ids: set[int] = field(default_factory=set)
    active_wall_started_at: float | None = None


@dataclass
class _PendingBatch:
    thread_id: int
    messages: list[Any] = field(default_factory=list)
    label: str | None = None
    flush_task: asyncio.Task[None] | None = None
