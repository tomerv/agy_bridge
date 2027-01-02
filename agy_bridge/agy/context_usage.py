"""Conversation context-window tracking, transcript breakdown, and tracked-file discovery."""

from __future__ import annotations

import json
import os
from dataclasses import dataclass
from pathlib import Path
from typing import Any

_TAIL_INITIAL_BYTES = 131_072
_TAIL_WIDENED_BYTES = 1_048_576
_GEMINI_FULL_WINDOW = 1_048_576
_GEMINI_AUTO_COMPACT_CEILING = 524_288
_CLAUDE_WINDOW = 200_000


@dataclass(frozen=True)
class ContextStatusInfo:
    """Compact conversation context-window snapshot for `/status`."""

    used: int | None
    size: int | None
    size_estimated: bool = False
    just_compacted: bool = False
    checkpoint_tokens: int | None = None
    turn_busy: bool = False


@dataclass(frozen=True)
class TrackedContextFile:
    """Metadata for a discovered rule, memory, or artifact file."""

    label: str
    path: str
    size_bytes: int
    est_tokens: int
    kind: str  # "rule" | "memory" | "artifact"


@dataclass(frozen=True)
class TranscriptTailContext:
    """Fast tail-derived context snapshot from `transcript.jsonl`."""

    used: int | None
    model: str | None
    just_compacted: bool
    checkpoint_tokens: int | None
    last_step_index: int | None


@dataclass(frozen=True)
class ContextBreakdown:
    """Full context-window breakdown rendered by `/context`."""

    conversation_id: str | None
    model: str | None
    used: int | None
    size: int | None
    size_estimated: bool
    auto_compact_ceiling: int | None
    just_compacted: bool
    turn_busy: bool
    used_source: str  # "acp_live" | "acp_cached" | "transcript" | "compacted" | "none"
    free: int | None
    system_and_tools_tokens: int
    rules_tokens: int
    checkpoint_buffer_tokens: int
    user_messages_tokens: int
    user_messages_count: int
    agent_responses_tokens: int
    agent_responses_count: int
    tool_calls_tokens: int
    tool_calls_count: int
    system_messages_tokens: int
    system_messages_count: int
    has_transcript_breakdown: bool
    checkpoint_count: int
    last_checkpoint_at: str | None
    last_checkpoint_summary_tokens: int | None
    steps_since_checkpoint: int
    rule_files: tuple[TrackedContextFile, ...]
    workspace_files: tuple[TrackedContextFile, ...]
    artifact_files: tuple[TrackedContextFile, ...]
    skills_count: int
    mcp_servers: tuple[str, ...]


def _parse_nonneg_int(val: Any) -> int | None:
    if isinstance(val, bool) or val is None:
        return None
    if isinstance(val, int):
        return val if val >= 0 else None
    if isinstance(val, float):
        if val != val or val < 0:
            return None
        return int(val)
    if isinstance(val, str):
        s = val.strip()
        if not s:
            return None
        try:
            parsed = int(s)
        except ValueError:
            return None
        return parsed if parsed >= 0 else None
    return None


def _parse_pos_int(val: Any) -> int | None:
    parsed = _parse_nonneg_int(val)
    return parsed if (parsed is not None and parsed > 0) else None


def _logs_dir_for(
    brain_dir: Path | str | None, conversation_id: str | None
) -> Path | None:
    if not brain_dir or not conversation_id:
        return None
    cid = str(conversation_id).strip()
    if not cid:
        return None
    return Path(brain_dir) / cid / ".system_generated" / "logs"


def transcript_full_path_for(
    brain_dir: Path | str | None, conversation_id: str | None
) -> Path | None:
    """Return `transcript_full.jsonl` if present, else fall back to `transcript.jsonl`."""
    logs_dir = _logs_dir_for(brain_dir, conversation_id)
    if logs_dir is None:
        return None
    full_path = logs_dir / "transcript_full.jsonl"
    if full_path.is_file():
        return full_path
    short_path = logs_dir / "transcript.jsonl"
    if short_path.is_file():
        return short_path
    return None


def _transcript_tail_path_for(
    brain_dir: Path | str | None, conversation_id: str | None
) -> Path | None:
    logs_dir = _logs_dir_for(brain_dir, conversation_id)
    if logs_dir is None:
        return None
    short_path = logs_dir / "transcript.jsonl"
    if short_path.is_file():
        return short_path
    full_path = logs_dir / "transcript_full.jsonl"
    if full_path.is_file():
        return full_path
    return None


def _effective_model_hint(
    model: str | None, model_spec: dict[str, Any] | None = None
) -> str:
    if isinstance(model, str) and model.strip():
        return model.strip()
    if isinstance(model_spec, dict):
        orch = model_spec.get("orchestrator")
        if isinstance(orch, dict):
            planner = orch.get("planner")
            if isinstance(planner, str) and planner.strip():
                return planner.strip()
        raw_model = model_spec.get("model")
        if isinstance(raw_model, str) and raw_model.strip():
            return raw_model.strip()
        raw_label = model_spec.get("label")
        if isinstance(raw_label, str) and raw_label.strip():
            return raw_label.strip()
    return ""


def infer_context_window(
    model: str | None, model_spec: dict[str, Any] | None = None
) -> tuple[int | None, bool]:
    """Infer estimated `(context_window_tokens, is_estimated)` from model metadata."""
    hint = _effective_model_hint(model, model_spec).lower()
    if not hint:
        return (None, True)
    if "claude" in hint:
        return (_CLAUDE_WINDOW, True)
    if "gemini" in hint or "orchestrator" in hint:
        return (_GEMINI_FULL_WINDOW, True)
    return (None, True)


def infer_auto_compact_ceiling(
    size: int | None,
    model: str | None,
    model_spec: dict[str, Any] | None = None,
) -> int | None:
    """Return observed auto-compaction ceiling for Gemini 1M-window sessions."""
    if size != _GEMINI_FULL_WINDOW:
        return None
    hint = _effective_model_hint(model, model_spec).lower()
    if "claude" in hint:
        return None
    if "gemini" in hint or "orchestrator" in hint or not hint:
        return _GEMINI_AUTO_COMPACT_CEILING
    return None


def _estimate_checkpoint_tokens(output_tokens: Any, content_chars: int) -> int:
    out_tok = _parse_nonneg_int(output_tokens) or 0
    char_est = round(content_chars / 4.0) if content_chars > 0 else 0
    return max(out_tok, char_est)


def _scan_tail_for_context(path: Path, max_bytes: int) -> tuple[dict[str, Any] | None, dict[str, Any] | None, int | None, bool]:
    """Read up to `max_bytes` from end of JSONL file; return `(last_cp, last_pr, last_step_idx, read_from_start)`."""
    with path.open("rb") as fh:
        file_size = fh.seek(0, os.SEEK_END)
        start = max(0, file_size - max_bytes)
        read_from_start = start == 0
        fh.seek(start)
        raw = fh.read()
    lines = raw.splitlines()
    if not read_from_start and lines:
        lines = lines[1:]

    last_cp: dict[str, Any] | None = None
    last_pr: dict[str, Any] | None = None
    last_step_idx: int | None = None

    for raw_line in lines:
        line = raw_line.strip()
        if not line:
            continue
        if (
            b'"CHECKPOINT"' not in line
            and b'"PLANNER_RESPONSE"' not in line
            and b'"step_index"' not in line
        ):
            continue
        try:
            obj = json.loads(line.decode("utf-8", errors="replace"))
        except (ValueError, TypeError):
            continue
        if not isinstance(obj, dict):
            continue
        si = _parse_nonneg_int(obj.get("step_index"))
        if si is not None and (last_step_idx is None or si > last_step_idx):
            last_step_idx = si
        step_type = obj.get("type")
        if step_type == "CHECKPOINT":
            last_cp = obj
        elif step_type == "PLANNER_RESPONSE":
            in_tok = _parse_nonneg_int(obj.get("input_tokens"))
            cr_tok = _parse_nonneg_int(obj.get("cache_read_tokens"))
            out_tok = _parse_nonneg_int(obj.get("output_tokens"))
            if in_tok is not None or cr_tok is not None or out_tok is not None:
                last_pr = obj
    return last_cp, last_pr, last_step_idx, read_from_start


def read_latest_transcript_context(
    brain_dir: Path | str | None, conversation_id: str | None
) -> TranscriptTailContext | None:
    """Fast tail-reader inspecting the latest `CHECKPOINT` / `PLANNER_RESPONSE` step."""
    path = _transcript_tail_path_for(brain_dir, conversation_id)
    if path is None:
        return None
    try:
        last_cp, last_pr, last_step_idx, from_start = _scan_tail_for_context(
            path, _TAIL_INITIAL_BYTES
        )
        if last_cp is None and last_pr is None and not from_start:
            last_cp, last_pr, last_step_idx, _ = _scan_tail_for_context(
                path, _TAIL_WIDENED_BYTES
            )
    except OSError:
        return None

    cp_idx = _parse_nonneg_int(last_cp.get("step_index")) if last_cp else None
    pr_idx = _parse_nonneg_int(last_pr.get("step_index")) if last_pr else None

    if last_cp is not None and (
        last_pr is None
        or (cp_idx is not None and pr_idx is not None and cp_idx > pr_idx)
    ):
        cp_chars = len(str(last_cp.get("content") or ""))
        cp_tok = _estimate_checkpoint_tokens(last_cp.get("output_tokens"), cp_chars)
        return TranscriptTailContext(
            used=None,
            model=None,
            just_compacted=True,
            checkpoint_tokens=cp_tok if cp_tok > 0 else None,
            last_step_index=last_step_idx,
        )

    if last_pr is not None:
        in_tok = _parse_nonneg_int(last_pr.get("input_tokens")) or 0
        cr_tok = _parse_nonneg_int(last_pr.get("cache_read_tokens")) or 0
        out_tok = _parse_nonneg_int(last_pr.get("output_tokens")) or 0
        raw_model = last_pr.get("model")
        model = raw_model.strip() if isinstance(raw_model, str) and raw_model.strip() else None
        return TranscriptTailContext(
            used=in_tok + cr_tok + out_tok,
            model=model,
            just_compacted=False,
            checkpoint_tokens=None,
            last_step_index=last_step_idx,
        )

    return None


def _resolve_authoritative_context(
    *,
    live_context: tuple[int | None, int | None, float] | None,
    cached_used: int | None,
    cached_size: int | None,
    cached_updated_at: float | None,
    tail_used: int | None,
    tail_model: str | None,
    tail_just_compacted: bool,
    tail_checkpoint_tokens: int | None,
    model_spec: dict[str, Any] | None,
    turn_busy: bool,
) -> tuple[int | None, int | None, bool, bool, str, int | None]:
    """Return `(used, size, size_estimated, just_compacted, used_source, checkpoint_tokens)`."""
    live_used: int | None = None
    live_size: int | None = None
    live_ts: float = 0.0
    if live_context is not None:
        live_used = _parse_nonneg_int(live_context[0])
        live_size = _parse_pos_int(live_context[1])
        live_ts = float(live_context[2] or 0.0)

    c_used = _parse_nonneg_int(cached_used)
    c_size = _parse_pos_int(cached_size)
    c_ts = float(cached_updated_at) if cached_updated_at is not None else None

    if live_size is not None:
        size, size_estimated = live_size, False
    elif c_size is not None:
        size, size_estimated = c_size, False
    else:
        size, size_estimated = infer_context_window(tail_model, model_spec)

    if turn_busy and live_used is not None:
        return (live_used, size, size_estimated, False, "acp_live", None)

    if tail_just_compacted:
        return (None, size, size_estimated, True, "compacted", tail_checkpoint_tokens)

    if live_used is not None and (c_used is None or c_ts is None or live_ts >= c_ts):
        return (live_used, size, size_estimated, False, "acp_live", None)
    if c_used is not None:
        return (c_used, size, size_estimated, False, "acp_cached", None)
    if tail_used is not None:
        return (tail_used, size, size_estimated, False, "transcript", None)
    return (None, size, size_estimated, False, "none", None)


def resolve_context_status(
    *,
    live_context: tuple[int | None, int | None, float] | None = None,
    cached_used: int | None = None,
    cached_size: int | None = None,
    cached_updated_at: float | None = None,
    tail_context: TranscriptTailContext | None = None,
    model_spec: dict[str, Any] | None = None,
    turn_busy: bool = False,
) -> ContextStatusInfo | None:
    """Resolve compact context status for `/status`, or None when nothing is known."""
    used, size, size_est, just_compacted, _source, cp_tok = _resolve_authoritative_context(
        live_context=live_context,
        cached_used=cached_used,
        cached_size=cached_size,
        cached_updated_at=cached_updated_at,
        tail_used=tail_context.used if tail_context is not None else None,
        tail_model=tail_context.model if tail_context is not None else None,
        tail_just_compacted=(
            tail_context.just_compacted if tail_context is not None else False
        ),
        tail_checkpoint_tokens=(
            tail_context.checkpoint_tokens if tail_context is not None else None
        ),
        model_spec=model_spec,
        turn_busy=turn_busy,
    )
    if used is None and not just_compacted and size is None:
        return None
    return ContextStatusInfo(
        used=used,
        size=size,
        size_estimated=size_est,
        just_compacted=just_compacted,
        checkpoint_tokens=cp_tok,
        turn_busy=turn_busy,
    )


def _make_tracked_file(
    path: Path, *, label: str, kind: str
) -> TrackedContextFile | None:
    try:
        st = path.stat()
    except OSError:
        return None
    if not path.is_file():
        return None
    size_bytes = int(st.st_size)
    est_tokens = max(1, round(size_bytes / 4.0)) if size_bytes > 0 else 0
    return TrackedContextFile(
        label=label,
        path=str(path),
        size_bytes=size_bytes,
        est_tokens=est_tokens,
        kind=kind,
    )


def _safe_resolve_key(path: Path) -> str:
    try:
        return str(path.resolve())
    except OSError:
        return str(path)


def discover_tracked_files(
    workspace_dir: Path | str | None,
    brain_dir: Path | str | None,
    conversation_id: str | None,
    *,
    home_dir: Path | None = None,
    settings_path: Path | None = None,
) -> tuple[
    tuple[TrackedContextFile, ...],
    tuple[TrackedContextFile, ...],
    tuple[TrackedContextFile, ...],
    int,
    tuple[str, ...],
]:
    """Discover always-on rules, on-demand memory, brain artifacts, skills count, and MCP servers."""
    home = home_dir if home_dir is not None else Path.home()
    ws = Path(workspace_dir) if workspace_dir else None

    seen_rules: set[str] = set()
    rule_files: list[TrackedContextFile] = []

    def _add_rule(candidate: Path, label: str) -> None:
        if not candidate.is_file():
            return
        key = _safe_resolve_key(candidate)
        if key in seen_rules:
            return
        tracked = _make_tracked_file(candidate, label=label, kind="rule")
        if tracked is None:
            return
        seen_rules.add(key)
        rule_files.append(tracked)

    if ws is not None:
        for name in ("AGENTS.md", "GEMINI.md", "CLAUDE.md"):
            _add_rule(ws / name, name)
        for rules_dir, prefix in (
            (ws / ".agents" / "rules", ".agents/rules"),
            (ws / ".gemini" / "rules", ".gemini/rules"),
        ):
            if rules_dir.is_dir():
                for child in sorted(rules_dir.glob("*.md")):
                    _add_rule(child, f"{prefix}/{child.name}")

    _add_rule(home / ".gemini" / "GEMINI.md", "~/.gemini/GEMINI.md")
    global_rules_dir = home / ".agents" / "rules"
    if global_rules_dir.is_dir():
        for child in sorted(global_rules_dir.glob("*.md")):
            _add_rule(child, f"~/.agents/rules/{child.name}")

    workspace_files: list[TrackedContextFile] = []
    if ws is not None:
        mem_file = _make_tracked_file(ws / "MEMORY.md", label="MEMORY.md", kind="memory")
        if mem_file is not None and mem_file.size_bytes > 0:
            workspace_files.append(mem_file)

    artifact_files: list[TrackedContextFile] = []
    if brain_dir and conversation_id and str(conversation_id).strip():
        conv_dir = Path(brain_dir) / str(conversation_id).strip()
        if conv_dir.is_dir():
            try:
                entries = list(conv_dir.iterdir())
            except OSError:
                entries = []
            for entry in entries:
                if entry.name.startswith(".") or entry.name == "scratch":
                    continue
                if entry.is_file():
                    tracked = _make_tracked_file(entry, label=entry.name, kind="artifact")
                    if tracked is not None:
                        artifact_files.append(tracked)
            artifact_files.sort(key=lambda item: (-item.size_bytes, item.label))

    seen_skills: set[str] = set()
    skill_roots = [
        home / ".gemini" / "antigravity-cli" / "builtin" / "skills",
        home / ".agents" / "skills",
    ]
    if ws is not None:
        skill_roots.append(ws / ".agents" / "skills")
    for root in skill_roots:
        if not root.is_dir():
            continue
        try:
            matches = sorted(root.glob("*/SKILL.md"))
        except OSError:
            continue
        for match in matches:
            if match.is_file():
                seen_skills.add(_safe_resolve_key(match))

    mcp_names: set[str] = set()
    mcp_paths = [home / ".gemini" / "antigravity-cli" / "mcp_config.json"]
    if settings_path is not None:
        mcp_paths.append(Path(settings_path))
    else:
        mcp_paths.append(home / ".gemini" / "antigravity-cli" / "settings.json")
    for cfg_path in mcp_paths:
        if not cfg_path.is_file():
            continue
        try:
            parsed = json.loads(cfg_path.read_text(encoding="utf-8"))
        except (OSError, ValueError, TypeError):
            continue
        if not isinstance(parsed, dict):
            continue
        servers = parsed.get("mcpServers")
        if not isinstance(servers, dict):
            continue
        for name, spec in servers.items():
            clean_name = str(name).strip()
            if not clean_name:
                continue
            if isinstance(spec, dict) and spec.get("disabled") is True:
                continue
            mcp_names.add(clean_name)

    return (
        tuple(rule_files),
        tuple(workspace_files),
        tuple(artifact_files),
        len(seen_skills),
        tuple(sorted(mcp_names)),
    )


def _allocate_proportional(total: int, weights: tuple[int, ...]) -> list[int]:
    """Allocate integer `total` across `weights` using largest-remainder rounding."""
    count = len(weights)
    if total <= 0 or count == 0:
        return [0] * count
    clean_weights = [max(0, int(w)) for w in weights]
    weight_sum = sum(clean_weights)
    if weight_sum <= 0:
        return [0] * count
    exact = [(total * w) / weight_sum for w in clean_weights]
    floors = [int(v) for v in exact]
    remainder = total - sum(floors)
    if remainder > 0:
        order = sorted(
            range(count),
            key=lambda i: (-(exact[i] - floors[i]), -clean_weights[i], i),
        )
        for i in order[:remainder]:
            floors[i] += 1
    return floors


def _scan_transcript_for_breakdown(path: Path) -> dict[str, Any]:
    """Two-pass transcript scan: binary checkpoint index, then full parse from last checkpoint."""
    checkpoint_count = 0
    last_cp_offset = 0

    with path.open("rb") as fh:
        while True:
            offset = fh.tell()
            raw_line = fh.readline()
            if not raw_line:
                break
            if b'"CHECKPOINT"' not in raw_line:
                continue
            try:
                obj = json.loads(raw_line.decode("utf-8", errors="replace"))
            except (ValueError, TypeError):
                continue
            if isinstance(obj, dict) and obj.get("type") == "CHECKPOINT":
                checkpoint_count += 1
                last_cp_offset = offset

    last_cp: dict[str, Any] | None = None
    first_pr_after_cp: dict[str, Any] | None = None
    last_pr: dict[str, Any] | None = None
    first_user_chars = 0
    user_chars = 0
    user_count = 0
    agent_chars = 0
    agent_count = 0
    tool_chars = 0
    tool_calls_count = 0
    sys_msg_chars = 0
    sys_msg_count = 0
    steps_since_cp = 0

    with path.open("rb") as fh:
        fh.seek(last_cp_offset)
        for raw_line in fh:
            line = raw_line.strip()
            if not line:
                continue
            try:
                obj = json.loads(line.decode("utf-8", errors="replace"))
            except (ValueError, TypeError):
                continue
            if not isinstance(obj, dict):
                continue
            step_type = obj.get("type")
            if step_type == "CHECKPOINT":
                last_cp = obj
                continue

            steps_since_cp += 1
            if step_type == "USER_INPUT":
                clen = len(str(obj.get("content") or ""))
                user_chars += clen
                user_count += 1
                if first_pr_after_cp is None:
                    first_user_chars += clen
            elif step_type == "PLANNER_RESPONSE":
                agent_count += 1
                agent_chars += len(str(obj.get("content") or ""))
                agent_chars += len(str(obj.get("thinking") or ""))
                tcs = obj.get("tool_calls")
                if isinstance(tcs, list) and tcs:
                    tool_calls_count += len(tcs)
                    try:
                        tool_chars += len(json.dumps(tcs, ensure_ascii=False))
                    except (TypeError, ValueError):
                        tool_chars += len(str(tcs))
                in_tok = _parse_nonneg_int(obj.get("input_tokens"))
                cr_tok = _parse_nonneg_int(obj.get("cache_read_tokens"))
                out_tok = _parse_nonneg_int(obj.get("output_tokens"))
                if in_tok is not None or cr_tok is not None or out_tok is not None:
                    if first_pr_after_cp is None:
                        first_pr_after_cp = obj
                    last_pr = obj
            elif step_type == "GENERIC":
                tool_chars += len(str(obj.get("content") or ""))
            elif step_type == "SYSTEM_MESSAGE":
                sys_msg_count += 1
                sys_msg_chars += len(str(obj.get("content") or ""))

    return {
        "checkpoint_count": checkpoint_count,
        "last_cp": last_cp,
        "first_pr_after_cp": first_pr_after_cp,
        "last_pr": last_pr,
        "first_user_chars": first_user_chars,
        "user_chars": user_chars,
        "user_count": user_count,
        "agent_chars": agent_chars,
        "agent_count": agent_count,
        "tool_chars": tool_chars,
        "tool_calls_count": tool_calls_count,
        "sys_msg_chars": sys_msg_chars,
        "sys_msg_count": sys_msg_count,
        "steps_since_cp": steps_since_cp,
    }


def inspect_conversation_context(
    *,
    brain_dir: Path | str | None,
    conversation_id: str | None,
    workspace_dir: Path | str | None,
    model_spec: dict[str, Any] | None = None,
    live_context: tuple[int | None, int | None, float] | None = None,
    cached_used: int | None = None,
    cached_size: int | None = None,
    cached_updated_at: float | None = None,
    turn_busy: bool = False,
    home_dir: Path | None = None,
    settings_path: Path | None = None,
) -> ContextBreakdown:
    """Inspect a conversation's active context usage, breakdown, checkpoints, and tracked files."""
    rule_files, workspace_files, artifact_files, skills_count, mcp_servers = (
        discover_tracked_files(
            workspace_dir,
            brain_dir,
            conversation_id,
            home_dir=home_dir,
            settings_path=settings_path,
        )
    )
    rules_est = sum(f.est_tokens for f in rule_files)

    cid = str(conversation_id).strip() if conversation_id and str(conversation_id).strip() else None
    if cid is None:
        size, size_est = infer_context_window(None, model_spec)
        return ContextBreakdown(
            conversation_id=None,
            model=None,
            used=None,
            size=size,
            size_estimated=size_est,
            auto_compact_ceiling=infer_auto_compact_ceiling(size, None, model_spec),
            just_compacted=False,
            turn_busy=turn_busy,
            used_source="none",
            free=size,
            system_and_tools_tokens=0,
            rules_tokens=rules_est,
            checkpoint_buffer_tokens=0,
            user_messages_tokens=0,
            user_messages_count=0,
            agent_responses_tokens=0,
            agent_responses_count=0,
            tool_calls_tokens=0,
            tool_calls_count=0,
            system_messages_tokens=0,
            system_messages_count=0,
            has_transcript_breakdown=False,
            checkpoint_count=0,
            last_checkpoint_at=None,
            last_checkpoint_summary_tokens=None,
            steps_since_checkpoint=0,
            rule_files=rule_files,
            workspace_files=workspace_files,
            artifact_files=artifact_files,
            skills_count=skills_count,
            mcp_servers=mcp_servers,
        )

    tpath = transcript_full_path_for(brain_dir, cid)
    scan: dict[str, Any] | None = None
    if tpath is not None:
        try:
            scan = _scan_transcript_for_breakdown(tpath)
        except OSError:
            scan = None

    checkpoint_count = int(scan["checkpoint_count"]) if scan else 0
    last_cp = scan["last_cp"] if scan else None
    first_pr = scan["first_pr_after_cp"] if scan else None
    last_pr = scan["last_pr"] if scan else None
    steps_since_cp = int(scan["steps_since_cp"]) if scan else 0

    last_cp_at = (
        str(last_cp.get("created_at") or "").strip() or None
        if isinstance(last_cp, dict)
        else None
    )
    cp_est = (
        _estimate_checkpoint_tokens(
            last_cp.get("output_tokens"), len(str(last_cp.get("content") or ""))
        )
        if isinstance(last_cp, dict)
        else 0
    )
    tail_just_compacted = bool(last_cp is not None and last_pr is None)

    tail_used: int | None = None
    tail_model: str | None = None
    if isinstance(last_pr, dict):
        tail_used = (
            (_parse_nonneg_int(last_pr.get("input_tokens")) or 0)
            + (_parse_nonneg_int(last_pr.get("cache_read_tokens")) or 0)
            + (_parse_nonneg_int(last_pr.get("output_tokens")) or 0)
        )
        raw_m = last_pr.get("model")
        if isinstance(raw_m, str) and raw_m.strip():
            tail_model = raw_m.strip()

    used, size, size_est, just_compacted, used_source, _cp_tok = (
        _resolve_authoritative_context(
            live_context=live_context,
            cached_used=cached_used,
            cached_size=cached_size,
            cached_updated_at=cached_updated_at,
            tail_used=tail_used,
            tail_model=tail_model,
            tail_just_compacted=tail_just_compacted,
            tail_checkpoint_tokens=cp_est if cp_est > 0 else None,
            model_spec=model_spec,
            turn_busy=turn_busy,
        )
    )
    ceiling = infer_auto_compact_ceiling(size, tail_model, model_spec)
    free = max(0, size - used) if (used is not None and size is not None) else None

    user_count = int(scan["user_count"]) if scan else 0
    agent_count = int(scan["agent_count"]) if scan else 0
    tool_calls_count = int(scan["tool_calls_count"]) if scan else 0
    sys_msg_count = int(scan["sys_msg_count"]) if scan else 0

    sys_tok = 0
    rules_tok = 0
    cp_tok = 0
    user_tok = 0
    agent_tok = 0
    tool_tok = 0
    sys_msg_tok = 0
    has_transcript_breakdown = False

    if used is not None and not just_compacted:
        if scan is not None and isinstance(first_pr, dict):
            first_in = (_parse_nonneg_int(first_pr.get("input_tokens")) or 0) + (
                _parse_nonneg_int(first_pr.get("cache_read_tokens")) or 0
            )
            first_user_est = min(first_in, round(int(scan["first_user_chars"]) / 3.5))
            baseline = max(0, min(used, first_in - first_user_est))
            cp_tok = min(baseline, cp_est) if checkpoint_count > 0 else 0
            rem_base = baseline - cp_tok
            rules_tok = min(rem_base, rules_est)
            sys_tok = rem_base - rules_tok
            conv_delta = max(0, used - baseline)
            weights = (
                int(scan["user_chars"]),
                int(scan["agent_chars"]),
                int(scan["tool_chars"]),
                int(scan["sys_msg_chars"]),
            )
            if conv_delta > 0:
                if sum(weights) > 0:
                    user_tok, agent_tok, tool_tok, sys_msg_tok = _allocate_proportional(
                        conv_delta, weights
                    )
                else:
                    sys_tok += conv_delta
            has_transcript_breakdown = True
        else:
            rules_tok = min(used, rules_est)
            sys_tok = used - rules_tok
            has_transcript_breakdown = False
    else:
        rules_tok = rules_est
        cp_tok = cp_est if checkpoint_count > 0 else 0
        has_transcript_breakdown = False

    return ContextBreakdown(
        conversation_id=cid,
        model=tail_model,
        used=used,
        size=size,
        size_estimated=size_est,
        auto_compact_ceiling=ceiling,
        just_compacted=just_compacted,
        turn_busy=turn_busy,
        used_source=used_source,
        free=free,
        system_and_tools_tokens=sys_tok,
        rules_tokens=rules_tok,
        checkpoint_buffer_tokens=cp_tok,
        user_messages_tokens=user_tok,
        user_messages_count=user_count,
        agent_responses_tokens=agent_tok,
        agent_responses_count=agent_count,
        tool_calls_tokens=tool_tok,
        tool_calls_count=tool_calls_count,
        system_messages_tokens=sys_msg_tok,
        system_messages_count=sys_msg_count,
        has_transcript_breakdown=has_transcript_breakdown,
        checkpoint_count=checkpoint_count,
        last_checkpoint_at=last_cp_at,
        last_checkpoint_summary_tokens=cp_est if checkpoint_count > 0 else None,
        steps_since_checkpoint=steps_since_cp,
        rule_files=rule_files,
        workspace_files=workspace_files,
        artifact_files=artifact_files,
        skills_count=skills_count,
        mcp_servers=mcp_servers,
    )
