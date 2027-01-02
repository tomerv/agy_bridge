"""Subprocess wrapper for `agy` headless streaming, `/usage`, and `agy models`."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
import shlex
import shutil
import signal
import time
from collections import deque
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

from agy_bridge.agy.context_usage import read_latest_transcript_context
from agy_bridge.agy.pricing import (
    compute_token_cost,
    extract_token_usage,
    read_transcript_model_usage,
    reconcile_transcript_cost,
    snapshot_transcript_offset,
)
from agy_bridge.core.trace import TraceLogger, preview_text
from agy_bridge.telegram.formatters import AcpStatusInfo

LOGGER = logging.getLogger("agy-bridge.runner")

STREAM_BUFFER_LIMIT = 16 * 1024 * 1024  # 16 MiB to handle large NDJSON lines.
DEFAULT_MID_TURN_IDLE_SECONDS = 2.5
_ANSI_RE = re.compile(r"\x1b\[[0-9;?]*[A-Za-z]")


class MidTurnFlusher:
    """Coordinate immediate and idle-timed mid-turn text flushes without overlap."""

    def __init__(
        self,
        *,
        tracker: TurnProgressTracker,
        on_mid_turn_text: Callable[[str, str], Awaitable[None]] | None,
        idle_seconds: float,
        is_cancelled: Callable[[], bool],
        trace_fn: Callable[..., None],
        thread_id: int | None,
        sid_fn: Callable[[], str | None],
    ) -> None:
        self._tracker = tracker
        self._on_mid_turn_text = on_mid_turn_text
        self._idle_seconds = idle_seconds
        self._is_cancelled = is_cancelled
        self._trace_fn = trace_fn
        self._thread_id = thread_id
        self._sid_fn = sid_fn
        self._lock = asyncio.Lock()
        self._idle_task: asyncio.Task[None] | None = None

    def cancel_idle(self) -> None:
        cur_task = asyncio.current_task()
        if (
            self._idle_task is not None
            and not self._idle_task.done()
            and self._idle_task is not cur_task
        ):
            self._idle_task.cancel()
        self._idle_task = None

    async def flush(self, reason: str) -> None:
        self.cancel_idle()
        if self._on_mid_turn_text is None or self._is_cancelled():
            return
        async with self._lock:
            msg = self._tracker.pop_mid_turn_text()
            if msg:
                self._trace_fn(
                    "mid_turn_flush",
                    tid=self._thread_id,
                    sid=self._sid_fn(),
                    reason=reason,
                    chars=len(msg),
                    preview=preview_text(msg, 100),
                )
                await self._on_mid_turn_text(msg, reason)

    def schedule_idle(self) -> None:
        if (
            self._on_mid_turn_text is None
            or self._idle_seconds <= 0
            or self._tracker.ask_question_active
        ):
            return
        self.cancel_idle()
        self._trace_fn(
            "mid_turn_idle_armed",
            tid=self._thread_id,
            sid=self._sid_fn(),
            delay_s=self._idle_seconds,
        )

        async def _wait_and_flush() -> None:
            try:
                await asyncio.sleep(self._idle_seconds)
            except asyncio.CancelledError:
                return
            self._trace_fn(
                "mid_turn_idle_fired",
                tid=self._thread_id,
                sid=self._sid_fn(),
            )
            await self.flush("idle")

        self._idle_task = asyncio.create_task(_wait_and_flush())

    async def close(self) -> None:
        pending_idle = self._idle_task
        self.cancel_idle()
        if pending_idle is not None:
            try:
                await pending_idle
            except asyncio.CancelledError:
                pass
        async with self._lock:
            pass


@dataclass
class AgyTurnResult:
    conversation_id: str | None
    final_text: str
    status: str
    duration_seconds: float | None
    total_tokens: int | None
    error: str | None
    cancelled: bool
    exit_code: int
    pending_questions: list[dict[str, Any]] | None = None
    dispatched: bool = True
    delivered_mid_turn_count: int = 0
    model: str | None = None
    token_usage: dict[str, int | None] | None = None
    cost_usd: dict[str, Any] | None = None
    context_used: int | None = None
    context_size: int | None = None


@dataclass
class AgyUpdateResult:
    ok: bool
    updated: bool
    before_version: str | None = None
    after_version: str | None = None
    output: str = ""
    error: str | None = None


def binary_fingerprint(agy_bin: str) -> tuple[int, int, int, int] | None:
    """Return (st_dev, st_ino, st_mtime_ns, st_size) for the resolved `agy` binary."""
    raw = Path(agy_bin)
    resolved: Path | None = None
    if raw.is_absolute() or raw.exists():
        resolved = raw
    else:
        found = shutil.which(agy_bin)
        if found:
            resolved = Path(found)
    if resolved is None:
        return None
    try:
        st = os.stat(resolved)
    except OSError:
        return None
    return (st.st_dev, st.st_ino, st.st_mtime_ns, st.st_size)


def _clean_cli_lines(raw: str) -> list[str]:
    """Strip ANSI escape codes and CR spinner overwrites into clean non-empty lines."""
    lines: list[str] = []
    for raw_line in raw.splitlines():
        clean = _ANSI_RE.sub("", raw_line)
        if "\r" in clean:
            clean = clean.split("\r")[-1]
        clean = clean.strip()
        if clean:
            lines.append(clean)
    return lines


class ActiveRun:
    """Handle to a running agy subprocess enabling immediate interruption."""

    def __init__(self, proc: asyncio.subprocess.Process) -> None:
        self.proc = proc
        self.cancelled = False
        self._cancel_task: asyncio.Task[None] | None = None

    def cancel(self) -> None:
        if self.proc.returncode is not None:
            return
        self.cancelled = True
        try:
            os.kill(self.proc.pid, signal.SIGINT)
        except ProcessLookupError:
            return
        if self._cancel_task is None:
            self._cancel_task = asyncio.create_task(self._escalate())

    async def _escalate(self) -> None:
        try:
            await asyncio.wait_for(self.proc.wait(), timeout=10.0)
            return
        except asyncio.TimeoutError:
            pass
        if self.proc.returncode is None:
            try:
                os.killpg(self.proc.pid, signal.SIGTERM)
            except ProcessLookupError:
                return
        try:
            await asyncio.wait_for(self.proc.wait(), timeout=5.0)
            return
        except asyncio.TimeoutError:
            pass
        if self.proc.returncode is None:
            try:
                os.killpg(self.proc.pid, signal.SIGKILL)
            except ProcessLookupError:
                pass


_READ_TOOLS = {"read_file", "view_file"}
_EDIT_TOOLS = {
    "edit_file",
    "replace_file_content",
    "multi_replace_file_content",
}
_BOILERPLATE_THOUGHTS = {
    "i'm thinking through how to approach this.",
    "thinking...",
    "let me think...",
    "let me think about this.",
}
_BOILERPLATE_THOUGHTS_NO_DOT = {s.rstrip(".") for s in _BOILERPLATE_THOUGHTS}


def _decode_transcript_arg(val: Any) -> Any:
    """Decode JSON-encoded string values found in transcript tool_calls args."""
    if not isinstance(val, str):
        return val
    try:
        return json.loads(val)
    except (json.JSONDecodeError, ValueError):
        return val


def _extract_thinking_summary(raw: str | None) -> str | None:
    """Return full non-boilerplate thought text with normalized spacing."""
    if not isinstance(raw, str):
        return None
    normalized = raw.replace("\r\n", "\n").replace("\r", "\n").strip()
    if not normalized:
        return None
    normalized = re.sub(r"\n{3,}", "\n\n", normalized)
    plain = " ".join(
        normalized.replace("**", "").replace("__", "").replace("`", "").split()
    ).casefold()
    if (
        not plain
        or plain in _BOILERPLATE_THOUGHTS
        or plain.rstrip(".") in _BOILERPLATE_THOUGHTS_NO_DOT
    ):
        return None
    return normalized


class TranscriptTailer:
    """Tails agy's live transcript.jsonl to recover thinking and tool args."""

    def __init__(
        self,
        brain_dir: Path,
        conversation_id: str | None = None,
        seek_end: bool = False,
    ) -> None:
        self.brain_dir = brain_dir
        self.conversation_id = conversation_id
        self._offset = 0
        self._by_step_index: dict[int, dict[str, Any]] = {}
        self._by_tool_name: dict[str, deque[dict[str, Any]]] = {}
        self._latest_thinking: str | None = None
        if conversation_id and seek_end:
            path = self._path()
            if path is not None:
                try:
                    if path.exists():
                        self._offset = path.stat().st_size
                except OSError:
                    self._offset = 0

    def attach(self, conversation_id: str) -> None:
        """Bind a newly discovered conversation ID starting at byte offset 0."""
        if not self.conversation_id and conversation_id:
            self.conversation_id = conversation_id

    def _path(self) -> Path | None:
        if not self.conversation_id:
            return None
        return (
            self.brain_dir
            / self.conversation_id
            / ".system_generated"
            / "logs"
            / "transcript.jsonl"
        )

    def poll(self) -> str | None:
        """Read any newly flushed complete NDJSON lines and return latest thinking summary."""
        path = self._path()
        if path is None:
            return None
        try:
            size = path.stat().st_size
        except OSError:
            return None
        if size < self._offset:
            self._offset = 0
        if size == self._offset:
            return None
        try:
            with path.open("rb") as fh:
                fh.seek(self._offset)
                data = fh.read()
        except OSError:
            return None

        last_nl = data.rfind(b"\n")
        if last_nl == -1:
            return None

        chunk = data[: last_nl + 1]
        self._offset += last_nl + 1
        new_thinking: str | None = None

        for raw_line in chunk.decode("utf-8", errors="replace").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(entry, dict) or entry.get("type") != "PLANNER_RESPONSE":
                continue

            summary = _extract_thinking_summary(entry.get("thinking"))
            if summary:
                new_thinking = summary
                self._latest_thinking = summary

            step_idx = entry.get("step_index")
            for idx, tc in enumerate(entry.get("tool_calls") or []):
                if not isinstance(tc, dict):
                    continue
                tname = str(tc.get("name") or "")
                raw_args = tc.get("args")
                args = (
                    {k: _decode_transcript_arg(v) for k, v in raw_args.items()}
                    if isinstance(raw_args, dict)
                    else {}
                )
                rec = {"name": tname, "args": args}
                if isinstance(step_idx, int):
                    self._by_step_index[step_idx + 1 + idx] = rec
                self._by_tool_name.setdefault(tname, deque(maxlen=16)).append(rec)

        return new_thinking

    def lookup_tool_args(
        self,
        step_index: int | None,
        tool_name: str,
        stream_params: dict[str, Any],
    ) -> dict[str, Any]:
        """Merge stream-json parameters with richer args recovered from transcript.jsonl."""
        self.poll()
        matched: dict[str, Any] | None = None

        if isinstance(step_index, int):
            cand = self._by_step_index.get(step_index)
            if cand is not None and (cand["name"] == tool_name or not tool_name):
                matched = cand

        if matched is None and tool_name:
            cand_q = self._by_tool_name.get(tool_name)
            if cand_q:
                if tool_name == "run_command" and isinstance(
                    stream_params.get("CommandLine"), str
                ):
                    cmd_line = stream_params["CommandLine"]
                    for item in reversed(cand_q):
                        if item["args"].get("CommandLine") == cmd_line:
                            matched = item
                            break
                if matched is None:
                    matched = cand_q[-1]
                if isinstance(step_index, int):
                    self._by_step_index[step_index] = matched

        merged = dict(stream_params)
        if matched is not None:
            for k, v in matched["args"].items():
                if k not in merged or merged[k] in (None, ""):
                    merged[k] = v
        return merged


_STEP_STATUS_ICONS = {
    "done": "✅",
    "in_progress": "🔄",
    "pending": "⬜",
    "skipped": "⏭️",
    "failed": "❌",
}


def _format_steps_header(steps: list[dict[str, Any]]) -> str | None:
    valid = [s for s in steps if isinstance(s, dict)]
    if not valid:
        return None
    total = len(valid)
    done_cnt = sum(1 for s in valid if s.get("status") in ("done", "skipped"))
    header = (
        f"📋 **Steps ({done_cnt}/{total} complete)**"
        if done_cnt == total
        else f"📋 **Steps ({done_cnt}/{total})**"
    )
    lines = [header]
    for s in valid:
        status = str(s.get("status") or "pending").strip().lower()
        icon = _STEP_STATUS_ICONS.get(status, "⬜")
        title = " ".join(str(s.get("title") or "").split()) or "(untitled)"
        if status == "in_progress":
            clean_title = title.replace("**", "")
            lines.append(f"{icon} **{clean_title}**")
        else:
            lines.append(f"{icon} {title}")
    return "\n".join(lines)


def _clean_basename(raw_path: Any) -> str | None:
    if not isinstance(raw_path, str) or not raw_path.strip():
        return None
    name = Path(raw_path.strip().rstrip("/")).name
    return name or None


def _inline_code(value: str) -> str:
    clean = " ".join(value.split())
    if not clean:
        return ""
    if "`" not in clean:
        return f"`{clean}`"
    max_run = max((len(m.group(0)) for m in re.finditer(r"`+", clean)), default=1)
    ticks = "`" * (max_run + 1)
    return f"{ticks} {clean} {ticks}"


def _extract_host(raw_url: Any) -> str | None:
    if not isinstance(raw_url, str) or not raw_url.strip():
        return None
    try:
        host = urlparse(raw_url.strip()).netloc
    except ValueError:
        return None
    return host or None


def _summarize_tool(
    step: dict[str, Any],
    active_steps: list[dict[str, Any]] | None = None,
    thought_hint: str | None = None,
    extra_params: dict[str, Any] | None = None,
) -> tuple[str, list[dict[str, Any]] | None]:
    tool_info = step.get("tool_info") or {}
    name = str(step.get("tool_name") or tool_info.get("name") or "")
    raw_params = tool_info.get("parameters")
    params: dict[str, Any] = dict(raw_params) if isinstance(raw_params, dict) else {}
    if isinstance(extra_params, dict):
        for k, v in extra_params.items():
            if k not in params or params[k] in (None, ""):
                params[k] = v

    updated_steps: list[dict[str, Any]] | None = active_steps
    if name == "update_steps" and isinstance(params.get("steps"), list):
        updated_steps = [s for s in params["steps"] if isinstance(s, dict)]
        header = _format_steps_header(updated_steps)
        return (header or "📋 Updating task checklist..."), updated_steps

    if name == "exit_plan_mode":
        return "📋 Plan ready — starting execution...", updated_steps
    if name == "enter_plan_mode":
        return "🧠 Reviewing progress & updating plan...", updated_steps

    summary = params.get("toolSummary")
    if name == "invoke_subagent":
        role = params.get("Role")
        if isinstance(role, str) and role.strip():
            msg = f"🤖 Working with subagent: {' '.join(role.split())}"
        else:
            msg = "🤖 Working with subagent..."
    elif isinstance(summary, str) and summary.strip():
        collapsed = " ".join(summary.split())
        msg = f"⚙️ {collapsed}"
    elif name in _READ_TOOLS:
        bname = _clean_basename(params.get("Path") or params.get("TargetFile"))
        msg = f"🔍 Reading {_inline_code(bname)}" if bname else "🔍 Reading files..."
    elif name in _EDIT_TOOLS:
        bname = _clean_basename(params.get("Path") or params.get("TargetFile"))
        msg = f"✏️ Editing {_inline_code(bname)}" if bname else "✏️ Editing files..."
    elif name == "write_file":
        bname = _clean_basename(params.get("Path") or params.get("TargetFile"))
        msg = f"✏️ Writing {_inline_code(bname)}" if bname else "✏️ Writing file..."
    elif name == "list_dir":
        bname = _clean_basename(params.get("DirectoryPath") or params.get("Path"))
        msg = (
            f"📂 Listing {_inline_code(f'{bname}/')}"
            if bname
            else "📂 Listing directory..."
        )
    elif name == "find_by_name":
        pat = params.get("Pattern")
        msg = (
            f"🔍 Finding {_inline_code(' '.join(str(pat).split()))}"
            if isinstance(pat, str) and pat.strip()
            else "🔍 Searching files..."
        )
    elif name == "grep_search":
        q = params.get("Query")
        if isinstance(q, str) and q.strip():
            q_clean = " ".join(q.split())
            msg = f"🔍 Searching for {_inline_code(q_clean)}"
        else:
            msg = "🔍 Searching code..."
    elif name == "search_web":
        q = params.get("query") or params.get("Query")
        if isinstance(q, str) and q.strip():
            q_clean = " ".join(q.split())
            msg = f"🌐 Searching web: {q_clean}"
        else:
            msg = "🌐 Searching the web..."
    elif name == "read_url_content" or name.startswith("browser_"):
        host = _extract_host(params.get("Url") or params.get("url"))
        if name == "read_url_content":
            msg = (
                f"🌐 Reading {_inline_code(host)}"
                if host
                else "🌐 Browsing web page..."
            )
        else:
            msg = (
                f"🌐 Browsing {_inline_code(host)}"
                if host
                else "🌐 Browsing web page..."
            )
    elif name == "schedule":
        dur = params.get("DurationSeconds")
        try:
            secs = int(dur) if dur is not None else None
        except (TypeError, ValueError):
            secs = None
        if secs is not None and secs > 0:
            if secs % 60 == 0:
                msg = f"⏱ Setting timer ({secs // 60}m)"
            else:
                msg = f"⏱ Setting timer ({secs}s)"
        else:
            msg = "⏱ Scheduling task..."
    elif name == "manage_task":
        action = str(params.get("Action") or "").strip().lower()
        msg = "🛑 Stopping background task..." if action == "kill" else "📋 Checking background task..."
    elif name == "generate_image":
        msg = "🎨 Generating image..."
    elif name == "run_command":
        msg = "⚙️ Running shell command..."
    else:
        human = " ".join(name.replace("_", " ").split())
        bname = _clean_basename(
            params.get("Path")
            or params.get("TargetFile")
            or params.get("FilePath")
            or params.get("DirectoryPath")
            or params.get("ScriptPath")
        )
        if human and bname:
            msg = f"⚙️ Running {human} ({_inline_code(bname)})"
        else:
            msg = f"⚙️ Running {human}..." if human else "⚙️ Processing step..."

    step_header = _format_steps_header(updated_steps or [])
    if step_header:
        return f"{step_header}\n\n→ {msg}", updated_steps
    return msg, updated_steps


def _extract_questions(raw_args: Any) -> list[dict[str, Any]] | None:
    """Normalize `ask_question` tool args into a validated question list."""
    if not isinstance(raw_args, dict):
        return None
    raw_qs = raw_args.get("questions")
    if not isinstance(raw_qs, list):
        return None
    normalized: list[dict[str, Any]] = []
    for item in raw_qs:
        if not isinstance(item, dict):
            continue
        q_text = str(item.get("question") or "").strip()
        raw_opts = item.get("options")
        if not q_text or not isinstance(raw_opts, list):
            continue
        opts = [str(opt).strip() for opt in raw_opts if str(opt).strip()]
        if not opts:
            continue
        normalized.append(
            {
                "question": q_text,
                "options": opts,
                "is_multi_select": bool(item.get("is_multi_select", False)),
            }
        )
    return normalized or None


@dataclass
class TurnProgressTracker:
    """Shared progress state machine for ACP and CLI streaming turns."""

    all_text_parts: list[str] = field(default_factory=list)
    segment_text_parts: list[str] = field(default_factory=list)
    thought_buffer: list[str] = field(default_factory=list)
    thinking_status: str = "🧠 Thinking..."
    thought_emitted: bool = False
    plan_ready_pending: bool = False
    active_steps: list[dict[str, Any]] | None = None
    last_thought_hint: str | None = None
    recent_tools: list[str] = field(default_factory=list)
    completed_tool_ids: set[str] = field(default_factory=set)
    response_chunk_count: int = 0
    response_started_at: float | None = None
    pending_questions: list[dict[str, Any]] | None = None
    pending_ask_tool_id: str | None = None
    pre_question_text: str = ""
    ask_question_active: bool = False
    delivered_mid_turn_count: int = 0

    def has_pending_text(self) -> bool:
        return (
            not self.ask_question_active
            and bool("".join(self.segment_text_parts).strip())
        )

    def pop_mid_turn_text(self) -> str | None:
        self.thought_emitted = False
        if self.ask_question_active or not self.segment_text_parts:
            return None
        text = "".join(self.segment_text_parts).strip()
        self.segment_text_parts.clear()
        self.response_chunk_count = 0
        self.response_started_at = None
        if not text:
            return None
        self.delivered_mid_turn_count += 1
        return text

    def _compose_status(self, current_action: str | None = None) -> str:
        sections: list[str] = []
        step_block = _format_steps_header(self.active_steps or [])
        if step_block:
            sections.append(step_block)
        tool_lines: list[str] = list(self.recent_tools)
        if current_action:
            if tool_lines or step_block:
                tool_lines.append(f"→ {current_action}")
            else:
                tool_lines.append(current_action)
        if tool_lines:
            sections.append("\n".join(tool_lines))
        return "\n\n".join(sections) if sections else "🧠 Thinking..."

    def on_thought_summary(
        self, summary: str | None, *, deduplicate: bool = False
    ) -> str | None:
        del summary, deduplicate
        return None

    def on_thought_chunk(self, delta: str) -> str | None:
        if not delta or self.ask_question_active or self.thought_emitted:
            return None
        self.thought_emitted = True
        if (
            "compact" in self.thinking_status.lower()
            and not self.recent_tools
            and not self.active_steps
        ):
            return None
        if self.plan_ready_pending and not self.recent_tools and not self.active_steps:
            return "📋 Plan ready — starting execution...\n→ 🧠 Thinking..."
        return self._compose_status("🧠 Thinking...")

    def on_tool_event(
        self,
        step: dict[str, Any],
        *,
        tool_name: str = "",
        args: dict[str, Any] | None = None,
        tool_id: str = "",
        is_done: bool = False,
        is_failed: bool = False,
        thought_override: str | None = None,
        extra_params: dict[str, Any] | None = None,
    ) -> str | None:
        del thought_override
        resolved_name = str(
            tool_name
            or step.get("tool_name")
            or (step.get("tool_info") or {}).get("name")
            or ""
        )
        if resolved_name == "ask_question":
            if not is_done:
                qs = _extract_questions(args)
                if qs:
                    if not self.ask_question_active:
                        self.pre_question_text = "".join(self.segment_text_parts).strip()
                        self.segment_text_parts.clear()
                        self.ask_question_active = True
                    self.pending_questions = qs
                    if tool_id:
                        self.pending_ask_tool_id = tool_id
                    return "❓ Preparing question..."
            elif not self.pending_ask_tool_id or tool_id == self.pending_ask_tool_id:
                self.pending_questions = None
                self.pending_ask_tool_id = None
                self.ask_question_active = False
            return None

        self.thought_buffer.clear()
        self.thought_emitted = False
        self.response_chunk_count = 0
        self.response_started_at = None
        if self.segment_text_parts:
            self.segment_text_parts.clear()

        if resolved_name == "update_steps":
            self.plan_ready_pending = False
            had_steps = bool(self.active_steps)
            raw_steps: Any = None
            for src in (
                args,
                (step.get("tool_info") or {}).get("parameters"),
                extra_params,
            ):
                if isinstance(src, dict) and isinstance(src.get("steps"), list):
                    raw_steps = src["steps"]
                    break
            if raw_steps is not None:
                self.active_steps = [s for s in raw_steps if isinstance(s, dict)]
            if not had_steps and self.active_steps:
                self.recent_tools.clear()
            return self._compose_status()

        if resolved_name == "exit_plan_mode":
            self.recent_tools.clear()
            self.active_steps = None
            if not is_done:
                self.plan_ready_pending = False
                return "📋 Preparing plan..."
            self.plan_ready_pending = True
            return "📋 Plan ready — starting execution..."

        self.plan_ready_pending = False
        leaf, _ = _summarize_tool(
            step,
            active_steps=None,
            extra_params=extra_params,
        )
        if is_done:
            mark = "✗" if is_failed else "✓"
            done_line = f"{mark} {leaf}"
            if not tool_id or tool_id not in self.completed_tool_ids:
                if tool_id:
                    self.completed_tool_ids.add(tool_id)
                if not self.recent_tools or self.recent_tools[-1] != done_line:
                    self.recent_tools.append(done_line)
            return self._compose_status("🧠 Analyzing results...")

        return self._compose_status(leaf)

    def on_subagent(self, roles: list[str]) -> str:
        self.thought_buffer.clear()
        self.thought_emitted = False
        self.plan_ready_pending = False
        self.response_chunk_count = 0
        self.response_started_at = None
        self.segment_text_parts.clear()
        label = ", ".join(roles) if roles else "subagent"
        return self._compose_status(f"🤖 Working with subagent: {label}")

    def on_text_delta(self, delta: str) -> str | None:
        self.all_text_parts.append(delta)
        if self.ask_question_active:
            return None
        self.thought_buffer.clear()
        self.thought_emitted = False
        self.plan_ready_pending = False
        self.segment_text_parts.append(delta)
        self.response_chunk_count += 1
        if self.response_started_at is None:
            self.response_started_at = time.monotonic()
        if self.response_chunk_count > 1:
            return None
        return self._compose_status("✍️ Writing response...")

    def final_text(self, fallback: str = "") -> str:
        if self.pending_questions:
            return self.pre_question_text
        seg = "".join(self.segment_text_parts).strip()
        if seg:
            return seg
        if self.delivered_mid_turn_count > 0:
            return ""
        return "".join(self.all_text_parts).strip() or fallback.strip()


def _build_child_env(
    thread_id: int | None = None,
    workspace_dir: Path | None = None,
    sock_path: Path | None = None,
    *,
    strip_topic_env: bool = False,
) -> dict[str, str]:
    env = os.environ.copy()
    env.pop("TELEGRAM_BOT_TOKEN", None)
    if strip_topic_env:
        env.pop("AGY_TOPIC_ID", None)
        env.pop("AGY_WORKSPACE_DIR", None)
    local_bin = "/home/agy/.local/bin"
    current_path = env.get("PATH", "")
    path_parts = [p for p in current_path.split(":") if p]
    if local_bin not in path_parts:
        env["PATH"] = f"{local_bin}:{current_path}" if current_path else local_bin
    if thread_id is not None:
        env["AGY_TOPIC_ID"] = str(thread_id)
    if workspace_dir is not None:
        env["AGY_WORKSPACE_DIR"] = str(workspace_dir)
    if sock_path is not None:
        env["AGY_BRIDGE_SOCK"] = str(sock_path)
    return env


def _format_timeout_seconds(timeout: float) -> str:
    val = float(timeout)
    return f"{int(val)}s" if val.is_integer() else f"{val:g}s"


async def _terminate_subprocess(proc: asyncio.subprocess.Process) -> None:
    """Terminate and reap a child subprocess cleanly after timeout or cancellation."""
    if proc.returncode is None:
        try:
            proc.terminate()
        except (ProcessLookupError, OSError):
            return
    try:
        await asyncio.wait_for(proc.wait(), timeout=2.0)
        return
    except asyncio.TimeoutError:
        pass
    except BaseException:
        if proc.returncode is None:
            try:
                proc.kill()
            except (ProcessLookupError, OSError):
                pass
        raise
    if proc.returncode is None:
        try:
            proc.kill()
        except (ProcessLookupError, OSError):
            return
        try:
            await asyncio.wait_for(proc.wait(), timeout=2.0)
        except (asyncio.TimeoutError, ProcessLookupError, OSError):
            pass


async def _communicate_with_timeout(
    proc: asyncio.subprocess.Process, timeout: float, label: str
) -> tuple[bytes, bytes]:
    """Wait for subprocess output with a bounded timeout and terminate on timeout/abort."""
    try:
        return await asyncio.wait_for(proc.communicate(), timeout=timeout)
    except asyncio.TimeoutError as exc:
        await _terminate_subprocess(proc)
        raise TimeoutError(
            f"{label} timed out after {_format_timeout_seconds(timeout)}"
        ) from exc
    except BaseException:
        await _terminate_subprocess(proc)
        raise


class AgyRunner:
    """Spawns agy in headless stream-json mode (or shared ACP) and queries usage/models."""

    def __init__(
        self,
        agy_bin: str = "/home/agy/.local/bin/agy",
        extra_args: list[str] | str = "",
        sock_path: str | Path = "/run/user/1001/agy-bridge/bridge.sock",
        brain_dir: str | Path | None = None,
        use_acp: bool = False,
        acp_idle_timeout: float = 0.0,
        settings_path: str | Path | None = None,
        trace: TraceLogger | None = None,
    ) -> None:
        self.agy_bin = agy_bin
        if isinstance(extra_args, list):
            self.extra_args = [str(a) for a in extra_args if str(a)]
        else:
            self.extra_args = shlex.split(extra_args) if extra_args.strip() else []
        self.sock_path = Path(sock_path)
        self.brain_dir = (
            Path(brain_dir)
            if brain_dir is not None
            else (Path.home() / ".gemini" / "antigravity-cli" / "brain")
        )
        self.settings_path = (
            Path(settings_path)
            if settings_path is not None
            else (Path.home() / ".gemini" / "antigravity-cli" / "settings.json")
        )
        self._trace = trace
        self._settings_cache: tuple[int, dict[str, Any] | None] | None = None
        self._update_lock = asyncio.Lock()
        self._version_cache: tuple[tuple[int, int, int, int], str] | None = None
        self.last_update_at: float | None = None
        self.last_update_result: AgyUpdateResult | None = None
        self._acp: Any = None
        if use_acp:
            from agy_bridge.agy.acp import AcpClient

            self._acp = AcpClient(
                agy_bin=self.agy_bin,
                extra_args=self.extra_args,
                sock_path=self.sock_path,
                idle_timeout=acp_idle_timeout,
                brain_dir=self.brain_dir,
                trace=self._trace,
            )

    def _trace_event(
        self,
        event: str,
        *,
        tid: int | None = None,
        sid: str | None = None,
        **fields: Any,
    ) -> None:
        if self._trace is not None:
            self._trace.log("cli", event, tid=tid, sid=sid, **fields)

    def _read_global_orchestrator(self) -> dict[str, Any] | None:
        try:
            mtime_ns = self.settings_path.stat().st_mtime_ns
        except OSError:
            self._settings_cache = None
            return None
        if self._settings_cache is not None and self._settings_cache[0] == mtime_ns:
            return self._settings_cache[1]
        orch: dict[str, Any] | None = None
        try:
            data = json.loads(self.settings_path.read_text(encoding="utf-8"))
            if isinstance(data, dict) and isinstance(data.get("orchestrator"), dict):
                orch = dict(data["orchestrator"])
        except (OSError, json.JSONDecodeError, ValueError):
            orch = None
        self._settings_cache = (mtime_ns, orch)
        return orch

    def _can_use_acp(self, model_spec: dict[str, Any] | None) -> bool:
        if self._acp is None:
            return False
        orch = (model_spec or {}).get("orchestrator") if isinstance(model_spec, dict) else None
        if not isinstance(orch, dict) or not orch:
            return True
        global_orch = self._read_global_orchestrator()
        return global_orch is not None and orch == global_orch

    async def close_session(self, conversation_id: str | None) -> None:
        if self._acp is not None and conversation_id:
            await self._acp.close_session(conversation_id)

    async def stop(self) -> None:
        if self._acp is not None:
            await self._acp.stop()

    def get_acp_status(self) -> AcpStatusInfo:
        """Return current shared `agy acp` process status (or disabled if CLI mode)."""
        if self._acp is None:
            return AcpStatusInfo(enabled=False, running=False)
        return self._acp.status_snapshot()

    def get_session_context(
        self, conversation_id: str | None
    ) -> tuple[int | None, int | None, float] | None:
        """Return live ACP `(used, size, updated_ts)` for `conversation_id`, if cached."""
        if self._acp is None or not conversation_id:
            return None
        return self._acp.get_session_context(conversation_id)

    def clear_session_context(
        self, conversation_id: str | None, *, keep_size: bool = False
    ) -> None:
        """Clear cached live ACP context usage for `conversation_id`."""
        if self._acp is None or not conversation_id:
            return
        self._acp.clear_session_context(conversation_id, keep_size=keep_size)

    async def get_agy_version(self, *, timeout: float = 10.0) -> str | None:
        """Return the installed `agy --version` string, or None if unavailable."""
        env = _build_child_env()
        try:
            proc = await asyncio.create_subprocess_exec(
                self.agy_bin,
                "--version",
                env=env,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout_b, _ = await _communicate_with_timeout(proc, timeout, "agy --version")
        except (OSError, TimeoutError, RuntimeError):
            self._version_cache = None
            return None
        if proc.returncode != 0:
            self._version_cache = None
            return None
        lines = _clean_cli_lines(stdout_b.decode("utf-8", errors="replace"))
        if not lines:
            self._version_cache = None
            return None
        ver = lines[0]
        if len(ver) > 64 or ver.startswith("{"):
            self._version_cache = None
            return None
        fp = binary_fingerprint(self.agy_bin)
        if fp is not None:
            self._version_cache = (fp, ver)
        return ver

    async def get_cached_agy_version(self, *, timeout: float = 10.0) -> str | None:
        """Return `agy --version`, cached by resolved binary fingerprint."""
        fp = binary_fingerprint(self.agy_bin)
        if fp is not None and self._version_cache is not None and self._version_cache[0] == fp:
            return self._version_cache[1]
        return await self.get_agy_version(timeout=timeout)

    async def update_agy(
        self,
        *,
        timeout: float = 90.0,
        reason: str = "manual",
        recycle_acp: bool = True,
    ) -> AgyUpdateResult:
        """Run `agy update` (serialized), compare binary/version, and optionally recycle ACP."""
        async with self._update_lock:
            fp_before = binary_fingerprint(self.agy_bin)
            before_ver = await self.get_agy_version(timeout=min(10.0, timeout))
            env = _build_child_env()
            env.pop("AGY_CLI_DISABLE_AUTO_UPDATE", None)
            try:
                try:
                    proc = await asyncio.create_subprocess_exec(
                        self.agy_bin,
                        "update",
                        env=env,
                        stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.PIPE,
                        limit=STREAM_BUFFER_LIMIT,
                    )
                    stdout_b, stderr_b = await _communicate_with_timeout(
                        proc, timeout, "agy update"
                    )
                except (OSError, TimeoutError, RuntimeError) as exc:
                    fp_after = binary_fingerprint(self.agy_bin)
                    updated = bool(
                        fp_before is not None
                        and fp_after is not None
                        and fp_after != fp_before
                    )
                    res = AgyUpdateResult(
                        ok=False,
                        updated=updated,
                        before_version=before_ver,
                        after_version=before_ver,
                        output="",
                        error=str(exc) or type(exc).__name__,
                    )
                    self.last_update_at = time.monotonic()
                    self.last_update_result = res
                    self._trace_event(
                        "agy_update",
                        reason=reason,
                        ok=res.ok,
                        updated=res.updated,
                        before_version=res.before_version,
                        after_version=res.after_version,
                        error=res.error,
                    )
                    return res

                out_lines = _clean_cli_lines(stdout_b.decode("utf-8", errors="replace"))
                err_lines = _clean_cli_lines(stderr_b.decode("utf-8", errors="replace"))
                clean_out = "\n".join(out_lines)
                clean_err = "\n".join(err_lines)
                combined_out = "\n".join(p for p in (clean_out, clean_err) if p)

                fp_after = binary_fingerprint(self.agy_bin)
                updated = bool(
                    fp_before is not None
                    and fp_after is not None
                    and fp_after != fp_before
                )
                after_ver = (
                    await self.get_agy_version(timeout=min(10.0, timeout))
                    if updated
                    else before_ver
                )
                ok = proc.returncode == 0
                err_msg = (
                    None
                    if ok
                    else (clean_err or clean_out or f"agy update exited {proc.returncode}")
                )
                res = AgyUpdateResult(
                    ok=ok,
                    updated=updated,
                    before_version=before_ver,
                    after_version=after_ver,
                    output=combined_out,
                    error=err_msg,
                )
                self.last_update_at = time.monotonic()
                self.last_update_result = res
                self._trace_event(
                    "agy_update",
                    reason=reason,
                    ok=res.ok,
                    updated=res.updated,
                    before_version=res.before_version,
                    after_version=res.after_version,
                    error=res.error,
                )
                return res
            finally:
                if recycle_acp and self._acp is not None:
                    await self._acp.recycle_if_stale(
                        reason=f"binary_updated_after_{reason}"
                    )

    async def run_turn(
        self,
        prompt: str,
        workspace_dir: Path,
        thread_id: int,
        conversation_id: str | None = None,
        model_spec: dict[str, Any] | None = None,
        on_start: Callable[[Any], None] | None = None,
        on_conversation_id: Callable[[str], Awaitable[None]] | None = None,
        on_progress: Callable[[str], Awaitable[None]] | None = None,
        on_mid_turn_text: Callable[[str, str], Awaitable[None]] | None = None,
        mid_turn_text_idle_seconds: float = DEFAULT_MID_TURN_IDLE_SECONDS,
        thinking_status: str = "🧠 Thinking...",
    ) -> AgyTurnResult:
        if self._can_use_acp(model_spec):
            return await self._acp.run_turn(
                prompt=prompt,
                workspace_dir=workspace_dir,
                thread_id=thread_id,
                conversation_id=conversation_id,
                model_spec=model_spec,
                on_start=on_start,
                on_conversation_id=on_conversation_id,
                on_progress=on_progress,
                on_mid_turn_text=on_mid_turn_text,
                mid_turn_text_idle_seconds=mid_turn_text_idle_seconds,
                thinking_status=thinking_status,
            )

        if self._acp is not None and conversation_id:
            await self._acp.close_session(conversation_id)

        return await self._run_cli_turn(
            prompt=prompt,
            workspace_dir=workspace_dir,
            thread_id=thread_id,
            conversation_id=conversation_id,
            model_spec=model_spec,
            on_start=on_start,
            on_conversation_id=on_conversation_id,
            on_progress=on_progress,
            on_mid_turn_text=on_mid_turn_text,
            mid_turn_text_idle_seconds=mid_turn_text_idle_seconds,
            thinking_status=thinking_status,
        )

    async def _run_cli_turn(
        self,
        *,
        prompt: str,
        workspace_dir: Path,
        thread_id: int,
        conversation_id: str | None,
        model_spec: dict[str, Any] | None,
        on_start: Callable[[Any], None] | None,
        on_conversation_id: Callable[[str], Awaitable[None]] | None,
        on_progress: Callable[[str], Awaitable[None]] | None,
        on_mid_turn_text: Callable[[str, str], Awaitable[None]] | None,
        mid_turn_text_idle_seconds: float,
        thinking_status: str,
    ) -> AgyTurnResult:
        cmd = [self.agy_bin, "-p", prompt, "--output-format", "stream-json"]
        if conversation_id:
            cmd.extend(["--conversation", conversation_id])
        if model_spec:
            model_id = model_spec.get("model")
            if isinstance(model_id, str) and model_id.strip():
                cmd.extend(["--model", model_id.strip()])
            orch = model_spec.get("orchestrator")
            if isinstance(orch, dict) and orch:
                cmd.extend(["--settings", json.dumps({"orchestrator": orch})])
        cmd.extend(self.extra_args)

        transcript_offset = (
            snapshot_transcript_offset(self.brain_dir, conversation_id)
            if conversation_id
            else 0
        )
        env = _build_child_env(thread_id, workspace_dir, self.sock_path)
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            cwd=str(workspace_dir),
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=STREAM_BUFFER_LIMIT,
            start_new_session=True,
        )
        run_handle = ActiveRun(proc)
        if on_start is not None:
            on_start(run_handle)
        self._trace_event(
            "cli_start",
            tid=thread_id,
            sid=conversation_id,
            prompt_len=len(prompt),
        )

        stderr_lines: list[str] = []

        async def _drain_stderr() -> None:
            assert proc.stderr is not None
            while True:
                raw = await proc.stderr.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", errors="replace").rstrip()
                if line:
                    stderr_lines.append(line)
                    if len(stderr_lines) > 40:
                        stderr_lines.pop(0)

        stderr_task = asyncio.create_task(_drain_stderr())

        resolved_conv_id = conversation_id
        tailer = TranscriptTailer(
            self.brain_dir,
            conversation_id=conversation_id,
            seek_end=bool(conversation_id),
        )
        tracker = TurnProgressTracker(thinking_status=thinking_status)
        flusher = MidTurnFlusher(
            tracker=tracker,
            on_mid_turn_text=on_mid_turn_text,
            idle_seconds=mid_turn_text_idle_seconds,
            is_cancelled=lambda: run_handle.cancelled,
            trace_fn=self._trace_event,
            thread_id=thread_id,
            sid_fn=lambda: resolved_conv_id,
        )

        result_text = ""
        status = "UNKNOWN"
        duration_seconds: float | None = None
        total_tokens: int | None = None
        token_usage: dict[str, int | None] | None = None
        cost_usd: dict[str, Any] | None = None
        active_model: str | None = None
        if isinstance(model_spec, dict):
            raw_m = model_spec.get("model")
            if isinstance(raw_m, str) and raw_m.strip():
                active_model = raw_m.strip()
        error_msg: str | None = None

        assert proc.stdout is not None
        try:
            while True:
                raw = await proc.stdout.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                try:
                    ev = json.loads(line)
                except json.JSONDecodeError:
                    LOGGER.debug("Non-JSON stdout from agy: %s", line[:200])
                    continue
                if not isinstance(ev, dict):
                    continue

                ev_type = ev.get("event")
                if ev_type == "init":
                    cid = ev.get("conversation_id")
                    if isinstance(cid, str) and cid:
                        resolved_conv_id = cid
                        tailer.attach(cid)
                        if on_conversation_id is not None:
                            await on_conversation_id(cid)
                    init_model = ev.get("model")
                    if not active_model and isinstance(init_model, str) and init_model.strip():
                        active_model = init_model.strip()
                    self._trace_event("cli_init", tid=thread_id, sid=resolved_conv_id)
                    if on_progress is not None:
                        await on_progress(thinking_status)
                elif ev_type == "step_update":
                    step = ev.get("step_update") or {}
                    step_type = step.get("step_type")
                    step_state = str(step.get("state") or "").upper() or None
                    log_tool: str | None = None
                    log_chars: int | None = None
                    progress_msg: str | None = None
                    if step_type == "tool":
                        step_idx = step.get("step_index")
                        tool_info = step.get("tool_info") or {}
                        tname = str(step.get("tool_name") or tool_info.get("name") or "")
                        log_tool = tname or None
                        flusher.cancel_idle()
                        if tname != "ask_question":
                            await flusher.flush("tool")
                        raw_params = tool_info.get("parameters")
                        stream_params = raw_params if isinstance(raw_params, dict) else {}
                        merged_params = tailer.lookup_tool_args(
                            step_idx if isinstance(step_idx, int) else None,
                            tname,
                            stream_params,
                        )
                        progress_msg = tracker.on_tool_event(
                            step,
                            tool_name=tname,
                            args=merged_params,
                            is_done=step_state == "DONE",
                            thought_override=tailer.poll(),
                            extra_params=merged_params,
                        )
                    elif step_type == "subagent" or step.get("subagent_info"):
                        flusher.cancel_idle()
                        await flusher.flush("subagent")
                        subs = (step.get("subagent_info") or {}).get("subagents") or []
                        roles = [
                            s.get("role") or s.get("type_name") or "subagent"
                            for s in subs
                            if isinstance(s, dict)
                        ]
                        progress_msg = tracker.on_subagent(roles)
                    elif step_type == "agent_response":
                        delta = step.get("text_delta")
                        if isinstance(delta, str) and delta:
                            log_chars = len(delta)
                            progress_msg = tracker.on_text_delta(delta)
                        elif step_state == "DONE":
                            flusher.cancel_idle()
                            await flusher.flush("step_done")
                            progress_msg = tracker.on_thought_summary(tailer.poll())
                    elif step_type == "error" or step.get("error"):
                        err = step.get("error")
                        if err:
                            error_msg = str(err)
                    self._trace_event(
                        "cli_step_update",
                        tid=thread_id,
                        sid=resolved_conv_id,
                        step_type=step_type,
                        tool=log_tool,
                        state=step_state,
                        chars=log_chars,
                    )
                    if progress_msg and on_progress is not None:
                        await on_progress(progress_msg)
                elif ev_type == "error":
                    err = ev.get("error")
                    if isinstance(err, dict):
                        error_msg = str(err.get("message") or err)
                    elif err:
                        error_msg = str(err)
                elif ev_type == "result":
                    res = ev.get("result") or {}
                    status = str(res.get("status") or status)
                    if res.get("duration_seconds") is not None:
                        try:
                            duration_seconds = float(res["duration_seconds"])
                        except (TypeError, ValueError):
                            pass
                    raw_usage = res.get("usage")
                    usage = raw_usage if isinstance(raw_usage, dict) else {}
                    if usage and usage.get("total_tokens") is not None:
                        try:
                            total_tokens = int(usage["total_tokens"])
                        except (TypeError, ValueError):
                            pass
                    token_usage = extract_token_usage(usage)
                    cost_usd = compute_token_cost(
                        active_model, usage, model_spec=model_spec
                    )
                    if res.get("error"):
                        error_msg = str(res["error"])
                    for field_name in ("text", "response", "message"):
                        val = res.get(field_name)
                        if isinstance(val, str) and val.strip():
                            result_text = val
                            break
        finally:
            await flusher.close()
            await stderr_task
            exit_code = await proc.wait()

        per_model = (
            read_transcript_model_usage(
                self.brain_dir,
                resolved_conv_id,
                start_offset=transcript_offset,
                model_spec=model_spec,
                fallback_model=active_model,
            )
            if resolved_conv_id
            else None
        )
        cost_usd, token_usage, total_tokens = reconcile_transcript_cost(
            per_model,
            token_usage=token_usage,
            total_tokens=total_tokens,
            fallback_cost_usd=cost_usd,
        )
        context_used: int | None = None
        if resolved_conv_id:
            tail_ctx = read_latest_transcript_context(self.brain_dir, resolved_conv_id)
            if tail_ctx is not None and not tail_ctx.just_compacted:
                context_used = tail_ctx.used

        final_text = tracker.final_text(fallback=result_text)

        if exit_code != 0 and not run_handle.cancelled and not error_msg:
            tail = "\n".join(stderr_lines[-5:]).strip()
            error_msg = tail or f"agy exited with status {exit_code}"

        if status == "UNKNOWN":
            status = "CANCELLED" if run_handle.cancelled else (
                "SUCCESS" if exit_code == 0 else "ERROR"
            )

        self._trace_event(
            "cli_result",
            tid=thread_id,
            sid=resolved_conv_id,
            status=status,
            duration_seconds=duration_seconds,
            total_tokens=total_tokens,
            model=active_model,
            token_usage=token_usage,
            cost_usd=(cost_usd["total_usd"] if cost_usd is not None else None),
            cost_breakdown=cost_usd,
            final_len=len(final_text),
            mid_turn_count=tracker.delivered_mid_turn_count,
            error=error_msg,
        )

        return AgyTurnResult(
            conversation_id=resolved_conv_id,
            final_text=final_text,
            status=status,
            duration_seconds=duration_seconds,
            total_tokens=total_tokens,
            error=error_msg,
            cancelled=run_handle.cancelled,
            exit_code=exit_code,
            delivered_mid_turn_count=tracker.delivered_mid_turn_count,
            model=active_model,
            token_usage=token_usage,
            cost_usd=cost_usd,
            context_used=context_used,
            context_size=None,
        )

    async def get_usage(self, cwd: Path | None = None, *, timeout: float = 30.0) -> dict[str, Any]:
        """Execute `agy -p /usage --output-format stream-json` and parse group quotas."""
        env = _build_child_env()
        proc = await asyncio.create_subprocess_exec(
            self.agy_bin,
            "-p",
            "/usage",
            "--output-format",
            "stream-json",
            cwd=str(cwd) if cwd else None,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=STREAM_BUFFER_LIMIT,
        )
        stdout_b, stderr_b = await _communicate_with_timeout(proc, timeout, "agy /usage")
        stdout_txt = stdout_b.decode("utf-8", errors="replace")
        stderr_txt = stderr_b.decode("utf-8", errors="replace").strip()

        usage_data: dict[str, Any] | None = None
        response_text = ""
        error_msg: str | None = None

        for raw_line in stdout_txt.splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                ev = json.loads(line)
            except json.JSONDecodeError:
                continue
            if not isinstance(ev, dict):
                continue
            if ev.get("event") == "command_result":
                cmd = ev.get("command") or {}
                if cmd.get("name") == "usage" and isinstance(cmd.get("data"), dict):
                    usage_data = cmd["data"]
            elif ev.get("event") == "result":
                res = ev.get("result") or {}
                response_text = str(res.get("response") or "")
                if res.get("error"):
                    error_msg = str(res["error"])
                cmd = res.get("command") or {}
                if usage_data is None and cmd.get("name") == "usage" and isinstance(cmd.get("data"), dict):
                    usage_data = cmd["data"]

        if proc.returncode != 0 and not usage_data:
            raise RuntimeError(error_msg or stderr_txt or f"agy /usage exited {proc.returncode}")
        if not usage_data:
            raise RuntimeError(error_msg or "No usage data returned by agy /usage")

        parsed_groups: list[dict[str, Any]] = []
        for grp in usage_data.get("groups") or []:
            if not isinstance(grp, dict):
                continue
            weekly_pct: float | None = None
            weekly_reset: str | None = None
            weekly_disabled = False
            five_hour_pct: float | None = None
            five_hour_reset: str | None = None
            five_hour_disabled = False
            buckets_out: list[dict[str, Any]] = []
            for b in grp.get("buckets") or []:
                if not isinstance(b, dict):
                    continue
                disabled = bool(b.get("disabled"))
                frac = b.get("remaining_fraction")
                pct = None if disabled else (float(frac) * 100.0 if frac is not None else None)
                win = str(b.get("window") or "")
                reset = b.get("reset_time")
                if win == "weekly":
                    weekly_disabled = disabled
                    weekly_pct = pct
                    weekly_reset = None if disabled else (str(reset) if reset else None)
                elif win == "5h":
                    five_hour_disabled = disabled
                    five_hour_pct = pct
                    five_hour_reset = None if disabled else (str(reset) if reset else None)
                buckets_out.append(
                    {
                        "id": b.get("id"),
                        "name": b.get("name"),
                        "window": win,
                        "disabled": disabled,
                        "pct": pct,
                        "reset_time": None if disabled else reset,
                        "description": b.get("description"),
                    }
                )
            pcts = [p for p in (weekly_pct, five_hour_pct) if p is not None]
            parsed_groups.append(
                {
                    "name": str(grp.get("name") or "Unknown"),
                    "description": str(grp.get("description") or ""),
                    "weekly_pct": weekly_pct,
                    "weekly_reset": weekly_reset,
                    "weekly_disabled": weekly_disabled,
                    "five_hour_pct": five_hour_pct,
                    "five_hour_reset": five_hour_reset,
                    "five_hour_disabled": five_hour_disabled,
                    "min_pct": min(pcts) if pcts else None,
                    "buckets": buckets_out,
                }
            )

        return {
            "description": str(usage_data.get("description") or ""),
            "groups": parsed_groups,
            "response": response_text,
        }

    async def get_usage_raw(self, cwd: Path | None = None, *, timeout: float = 30.0) -> str:
        """Execute `agy -p /usage --output-format json` and return raw output without parsing."""
        env = _build_child_env()
        proc = await asyncio.create_subprocess_exec(
            self.agy_bin,
            "-p",
            "/usage",
            "--output-format",
            "json",
            cwd=str(cwd) if cwd else None,
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=STREAM_BUFFER_LIMIT,
        )
        stdout_b, stderr_b = await _communicate_with_timeout(proc, timeout, "agy /usage")
        stdout_txt = stdout_b.decode("utf-8", errors="replace").strip()
        stderr_txt = stderr_b.decode("utf-8", errors="replace").strip()
        if stdout_txt:
            if proc.returncode != 0 and stderr_txt:
                return f"{stdout_txt}\n\n[stderr (exit {proc.returncode})]\n{stderr_txt}"
            return stdout_txt
        if stderr_txt:
            return (
                f"[exit {proc.returncode}]\n{stderr_txt}"
                if proc.returncode != 0
                else stderr_txt
            )
        return f"(empty output, exit {proc.returncode})"

    async def list_models(self, *, timeout: float = 30.0) -> list[tuple[str, str]]:
        """Run `agy models` and return [(slug, display_label), ...]."""
        env = _build_child_env()
        proc = await asyncio.create_subprocess_exec(
            self.agy_bin,
            "models",
            env=env,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout_b, _ = await _communicate_with_timeout(proc, timeout, "agy models")
        raw = stdout_b.decode("utf-8", errors="replace")
        models: list[tuple[str, str]] = []
        for clean in _clean_cli_lines(raw):
            if clean.startswith("Fetching available models"):
                continue
            parts = clean.split(None, 1)
            if len(parts) == 2 and "-" in parts[0]:
                models.append((parts[0].strip(), parts[1].strip()))
        return models
