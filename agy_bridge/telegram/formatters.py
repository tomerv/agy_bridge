"""Formatting helpers and quota/model selection logic for Telegram replies."""

from __future__ import annotations

import html
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from agy_bridge.agy.context_usage import (
    ContextBreakdown,
    ContextStatusInfo,
    _allocate_proportional,
)
from agy_bridge.core.config import BridgeConfig
from agy_bridge.core.store import (
    SENDER_BOT,
    SENDER_BOT_IPC,
    SENDER_USER,
    SENDER_USER_COMMAND,
)
from agy_bridge.core.workspace import resolve_topic_label


@dataclass(frozen=True)
class DiskUsage:
    """Mounted filesystem storage metrics for `/status` display."""

    mountpoint: str
    used_bytes: int
    total_bytes: int
    free_bytes: int
    pct: float


@dataclass(frozen=True)
class AcpStatusInfo:
    """Snapshot of the shared `agy acp` subprocess state for `/status` display."""

    enabled: bool
    running: bool
    version: str | None = None
    uptime_seconds: float | None = None
    pid: int | None = None
    sessions: int = 0
    active_turns: int = 0
    binary_updated: bool = False
    recycle_pending: bool = False


def progress_bar(pct: float, width: int = 10) -> str:
    """Render a compact Unicode bar for 0..100 percentages."""
    clamped = max(0.0, min(100.0, pct))
    filled = int(round((clamped / 100.0) * width))
    return ("▓" * filled) + ("░" * (width - filled))


def format_size(num_bytes: int) -> str:
    """Format byte counts cleanly for Telegram display."""
    if num_bytes < 1024:
        return f"{num_bytes} B"
    if num_bytes < 1024 * 1024:
        return f"{num_bytes / 1024:.1f} KB"
    return f"{num_bytes / (1024 * 1024):.1f} MB"


def read_uptime_str() -> str:
    """Read Linux host uptime from /proc/uptime."""
    try:
        raw = Path("/proc/uptime").read_text(encoding="utf-8").split()[0]
        secs = int(float(raw))
    except Exception:
        return "unknown"
    days, rem = divmod(secs, 86400)
    hours, rem = divmod(rem, 3600)
    mins, _ = divmod(rem, 60)
    parts: list[str] = []
    if days:
        parts.append(f"{days}d")
    if hours or days:
        parts.append(f"{hours}h")
    parts.append(f"{mins}m")
    return " ".join(parts)


_HEX_CHARS = frozenset("0123456789abcdefABCDEF")


def format_duration_str(seconds: float) -> str:
    """Format an elapsed or remaining duration concisely (e.g. '42s', '5m', '3h 12m', '1d 2h 0m')."""
    secs = max(0, int(seconds))
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        return f"{secs // 60}m"
    if secs < 86400:
        hours, rem = divmod(secs, 3600)
        mins = rem // 60
        return f"{hours}h {mins}m" if mins else f"{hours}h"
    days, rem = divmod(secs, 86400)
    hours, rem = divmod(rem, 3600)
    mins = rem // 60
    return f"{days}d {hours}h {mins}m"


def _extract_short_sha(raw: str) -> str | None:
    candidate = raw.strip()
    if len(candidate) >= 7 and all(ch in _HEX_CHARS for ch in candidate):
        return candidate[:7].lower()
    return None


def read_git_rev(repo_dir: Path) -> str | None:
    """Return the 7-char short git commit SHA for `repo_dir`, or None if unavailable."""
    git_dir = repo_dir / ".git"
    try:
        head_text = (git_dir / "HEAD").read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not head_text:
        return None
    if not head_text.startswith("ref: "):
        return _extract_short_sha(head_text)

    ref_name = head_text[5:].strip()
    if not ref_name:
        return None
    try:
        ref_path = (git_dir / ref_name).resolve()
        if ref_path.is_file():
            sha = _extract_short_sha(ref_path.read_text(encoding="utf-8"))
            if sha:
                return sha
    except OSError:
        pass

    packed = git_dir / "packed-refs"
    try:
        for raw_line in packed.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line or line.startswith("#") or line.startswith("^"):
                continue
            parts = line.split(None, 1)
            if len(parts) == 2 and parts[1].strip() == ref_name:
                sha = _extract_short_sha(parts[0])
                if sha:
                    return sha
    except OSError:
        pass
    return None


_WATCHDOG_BOOTSTATUS_FLAGS: tuple[tuple[int, str], ...] = (
    (0x0020, "watchdog reset"),
    (0x0001, "overheat"),
    (0x0002, "fan fault"),
    (0x0010, "power undervoltage"),
    (0x0040, "power overvoltage"),
    (0x0004, "external relay 1"),
    (0x0008, "external relay 2"),
)


def read_boot_id(path: Path = Path("/proc/sys/kernel/random/boot_id")) -> str | None:
    """Read Linux kernel per-boot UUID from procfs."""
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    return raw or None


def read_watchdog_bootstatus(
    path: Path = Path("/sys/class/watchdog/watchdog0/bootstatus"),
) -> int | None:
    """Read hardware watchdog bootstatus bitmask from sysfs."""
    try:
        raw = path.read_text(encoding="utf-8").strip()
    except OSError:
        return None
    if not raw:
        return None
    try:
        return int(raw, 0)
    except ValueError:
        return None


def describe_watchdog_bootstatus(bootstatus: int) -> str:
    """Decode Linux WDIOF_* watchdog bootstatus flags into a readable summary."""
    if bootstatus == 0:
        return "normal / non-watchdog reset"
    parts: list[str] = []
    remaining = bootstatus
    for bit, desc in _WATCHDOG_BOOTSTATUS_FLAGS:
        if remaining & bit:
            parts.append(desc)
            remaining &= ~bit
    if remaining:
        parts.append(f"flags 0x{remaining:x}")
    return ", ".join(parts)


def format_reboot_notice_html(
    *,
    hostname: str,
    uptime: str,
    boot_id: str,
    bootstatus: int | None,
) -> str:
    """Render Telegram HTML alert when the host boots with a new kernel boot_id."""
    if bootstatus is not None and (bootstatus & 0x0020):
        header = "<b>⚠️ Host rebooted — watchdog reset</b>"
    elif bootstatus is not None and bootstatus != 0:
        header = "<b>⚠️ Host rebooted</b>"
    else:
        header = "<b>🔄 Host rebooted</b>"

    lines = [
        header,
        f"  • <b>Host:</b> <code>{html.escape(hostname)}</code>",
        f"  • <b>Uptime:</b> {html.escape(uptime)}",
    ]
    if bootstatus is not None:
        status_val = f"0x{bootstatus:x}" if bootstatus else "0"
        desc = describe_watchdog_bootstatus(bootstatus)
        lines.append(
            f"  • <b>Watchdog bootstatus:</b> <code>{status_val}</code> ({html.escape(desc)})"
        )
    lines.append(f"  • <b>Boot ID:</b> <code>{html.escape(boot_id[:8])}</code>")
    return "\n".join(lines)


def _parse_iso_utc(iso_str: str | None) -> datetime | None:
    """Parse an ISO-8601 timestamp string into a UTC-aware datetime."""
    if not iso_str:
        return None
    try:
        dt = datetime.fromisoformat(iso_str)
    except ValueError:
        return None
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def format_relative_reset(iso_str: str | None, now: datetime | None = None) -> str:
    """Format an ISO-8601 UTC timestamp as remaining time (e.g. 'in 4h 36m')."""
    if not iso_str:
        return "—"
    dt = _parse_iso_utc(iso_str)
    if dt is None:
        return str(iso_str)
    ref = now if now is not None else datetime.now(timezone.utc)
    delta_seconds = int((dt - ref).total_seconds())
    if delta_seconds <= 0:
        return "soon"
    if delta_seconds < 60:
        return "in <1m"
    total_mins = max(1, (delta_seconds + 30) // 60)
    hours, mins = divmod(total_mins, 60)
    if hours > 0 and mins > 0:
        return f"in {hours}h {mins}m"
    if hours > 0:
        return f"in {hours}h"
    return f"in {mins}m"


def format_reset_time(
    iso_str: str | None,
    now: datetime | None = None,
    always_include_date: bool = False,
) -> str:
    """Format an ISO-8601 UTC timestamp into a concise human-readable string."""
    if not iso_str:
        return "—"
    dt = _parse_iso_utc(iso_str)
    if dt is None:
        return str(iso_str)
    ref = now if now is not None else datetime.now(timezone.utc)
    if not always_include_date and dt.date() == ref.date():
        return dt.strftime("%H:%M UTC")
    return dt.strftime("%b %d %H:%M UTC")


WEEKLY_QUOTA_INTERVAL_SECONDS = 7 * 86400


@dataclass(frozen=True)
class WeeklyQuotaCycle:
    """Resolved ongoing 7-day quota interval `[start_ts, reset_ts]`."""

    group_name: str
    start_ts: float
    reset_ts: float
    reset_iso: str
    projected: bool = False
    stale_fallback: bool = False


def extract_weekly_reset_from_usage(
    usage: dict[str, Any], primary_group_name: str
) -> tuple[str, float, str] | None:
    """Extract `(group_name, reset_ts, reset_iso)` for the primary quota group."""
    groups = [g for g in (usage.get("groups") or []) if isinstance(g, dict)]
    if not groups:
        return None

    primary_cf = primary_group_name.strip().casefold()
    for grp in groups:
        if str(grp.get("name") or "").strip().casefold() == primary_cf:
            if grp.get("weekly_disabled"):
                return None
            raw_reset = grp.get("weekly_reset")
            dt = _parse_iso_utc(str(raw_reset) if raw_reset else None)
            if dt is not None and dt.year > 1970:
                return (
                    str(grp.get("name") or primary_group_name),
                    dt.timestamp(),
                    str(raw_reset),
                )
            return None

    for grp in groups:
        if grp.get("weekly_disabled"):
            continue
        raw_reset = grp.get("weekly_reset")
        dt = _parse_iso_utc(str(raw_reset) if raw_reset else None)
        if dt is not None and dt.year > 1970:
            return (
                str(grp.get("name") or "Unknown"),
                dt.timestamp(),
                str(raw_reset),
            )
    return None


def build_weekly_quota_cycle(
    group_name: str,
    reset_ts: float,
    reset_iso: str,
    *,
    projected: bool = False,
    stale_fallback: bool = False,
) -> WeeklyQuotaCycle:
    """Build a 7-day quota cycle ending at `reset_ts`."""
    r_ts = float(reset_ts)
    return WeeklyQuotaCycle(
        group_name=group_name,
        start_ts=r_ts - WEEKLY_QUOTA_INTERVAL_SECONDS,
        reset_ts=r_ts,
        reset_iso=reset_iso,
        projected=projected,
        stale_fallback=stale_fallback,
    )


def project_weekly_quota_cycle(
    group_name: str,
    last_reset_ts: float,
    *,
    now_ts: float,
    stale_fallback: bool = False,
) -> WeeklyQuotaCycle:
    """Project forward from a past reset anchor in 7-day steps so `start <= now < reset`."""
    anchor = float(last_reset_ts)
    elapsed = max(0.0, float(now_ts) - anchor)
    periods = int(elapsed // WEEKLY_QUOTA_INTERVAL_SECONDS)
    start_ts = anchor + periods * WEEKLY_QUOTA_INTERVAL_SECONDS
    next_reset_ts = start_ts + WEEKLY_QUOTA_INTERVAL_SECONDS
    next_reset_iso = datetime.fromtimestamp(next_reset_ts, tz=timezone.utc).strftime(
        "%Y-%m-%dT%H:%M:%SZ"
    )
    return WeeklyQuotaCycle(
        group_name=group_name,
        start_ts=start_ts,
        reset_ts=next_reset_ts,
        reset_iso=next_reset_iso,
        projected=True,
        stale_fallback=stale_fallback,
    )


def format_weekly_cycle_subtitle(
    cycle: WeeklyQuotaCycle, *, now: datetime | None = None
) -> str:
    """Render a concise subtitle describing the ongoing 7-day quota interval."""
    ref = now if now is not None else datetime.now().astimezone()
    tz = ref.tzinfo or timezone.utc
    start_dt = datetime.fromtimestamp(cycle.start_ts, tz=tz)
    reset_dt = datetime.fromtimestamp(cycle.reset_ts, tz=tz)
    start_tz = start_dt.tzname() or ""
    reset_tz = reset_dt.tzname() or ""
    if start_tz and start_tz == reset_tz:
        window_str = (
            f"{start_dt.strftime('%b %d %H:%M')} – {reset_dt.strftime('%b %d %H:%M')} {start_tz}"
        )
    elif start_tz or reset_tz:
        window_str = (
            f"{start_dt.strftime('%b %d %H:%M %Z').strip()} – "
            f"{reset_dt.strftime('%b %d %H:%M %Z').strip()}"
        )
    else:
        window_str = f"{start_dt.strftime('%b %d %H:%M')} – {reset_dt.strftime('%b %d %H:%M')}"

    if cycle.stale_fallback:
        status_str = "estimated from cached reset; /usage unavailable"
    elif cycle.projected:
        status_str = "since last reset; new cycle not active yet"
    else:
        rem_s = cycle.reset_ts - ref.timestamp()
        status_str = (
            "resets soon" if rem_s <= 0 else f"resets in {format_duration_str(rem_s)}"
        )
    return f"{cycle.group_name}: {window_str} ({status_str})"


def format_weekly_reset(iso_str: str | None, now: datetime | None = None) -> str:
    """Format weekly reset: relative hours/minutes if < 1 day away, otherwise date+time."""
    if not iso_str:
        return "—"
    dt = _parse_iso_utc(iso_str)
    if dt is None:
        return str(iso_str)
    ref = now if now is not None else datetime.now(timezone.utc)
    if (dt - ref).total_seconds() < 86400:
        return format_relative_reset(iso_str, now=ref)
    return format_reset_time(iso_str, now=ref, always_include_date=True)


def _format_storage_pair(used_bytes: int, total_bytes: int) -> str:
    """Format used/total byte counts using a common binary unit (MiB, GiB, or TiB)."""
    if total_bytes >= 1024**4:
        unit, divisor = "TiB", 1024**4
    elif total_bytes >= 1024**3:
        unit, divisor = "GiB", 1024**3
    else:
        unit, divisor = "MiB", 1024**2
    return f"{used_bytes / divisor:.1f}/{total_bytes / divisor:.1f} {unit}"


def _format_acp_status_line(
    acp_status: AcpStatusInfo, agy_cli_version: str | None
) -> str:
    if not acp_status.enabled:
        return "<i>disabled (CLI mode)</i>"
    if not acp_status.running:
        return "⚪ idle / not started"

    version_mismatch = bool(
        agy_cli_version and acp_status.version and agy_cli_version != acp_status.version
    )
    is_warn = acp_status.binary_updated or acp_status.recycle_pending or version_mismatch
    badge = "🟡" if is_warn else "🟢"
    ver_html = (
        f"<code>{html.escape(acp_status.version)}</code>"
        if acp_status.version
        else "<i>unknown</i>"
    )
    if acp_status.binary_updated:
        suffix = " (stale — recycles when idle)"
    elif version_mismatch:
        suffix = " (version mismatch)"
    elif acp_status.recycle_pending:
        suffix = " (recycle queued)"
    else:
        suffix = ""

    details = [f"{badge} {ver_html}{suffix}"]
    if acp_status.uptime_seconds is not None:
        details.append(f"up {html.escape(format_duration_str(acp_status.uptime_seconds))}")
    sess_lbl = "session" if acp_status.sessions == 1 else "sessions"
    details.append(f"{acp_status.sessions} {sess_lbl}")
    if acp_status.pid is not None:
        details.append(f"PID <code>{acp_status.pid}</code>")
    return " · ".join(details)


def _format_context_status_line(ctx: ContextStatusInfo) -> str | None:
    if ctx.just_compacted:
        details = ["compacted"]
        if ctx.checkpoint_tokens is not None and ctx.checkpoint_tokens > 0:
            details.append(f"~{format_tokens_short(ctx.checkpoint_tokens)} summary")
        if ctx.size is not None and ctx.size > 0:
            prefix = "~" if ctx.size_estimated else ""
            details.append(f"{prefix}{format_tokens_short(ctx.size)} limit")
        return f"<code>{progress_bar(0.0, width=8)}</code> {' · '.join(details)}"
    if ctx.used is not None and ctx.size is not None and ctx.size > 0:
        pct = (ctx.used / ctx.size) * 100.0
        size_prefix = "~" if ctx.size_estimated else ""
        live_suffix = " · live" if ctx.turn_busy else ""
        return (
            f"<code>{progress_bar(pct, width=8)}</code> "
            f"{format_tokens_short(ctx.used)} / {size_prefix}{format_tokens_short(ctx.size)} "
            f"({pct:.0f}%){live_suffix}"
        )
    if ctx.used is not None:
        live_suffix = " · live" if ctx.turn_busy else ""
        return f"{format_tokens_short(ctx.used)} tokens{live_suffix}"
    return None


def _fmt_context_pct(tokens: int, size: int | None) -> str:
    if size is None or size <= 0:
        return ""
    if tokens <= 0:
        return "0%"
    pct = (tokens / size) * 100.0
    if pct < 0.05:
        return "&lt;0.1%"
    return f"{pct:.1f}%"


def render_context_grid(
    breakdown: ContextBreakdown, *, rows: int = 4, cols: int = 25
) -> str:
    """Render a proportional ASCII grid of context window occupancy with uniform width."""
    total_cells = max(1, rows * cols)
    size = breakdown.size
    used = breakdown.used
    if (
        size is None
        or size <= 0
        or used is None
        or used <= 0
        or breakdown.just_compacted
    ):
        cells = "." * total_cells
    else:
        filled = max(1, min(total_cells, int(round((used / size) * total_cells))))
        baseline_tok = (
            breakdown.system_and_tools_tokens
            + breakdown.rules_tokens
            + breakdown.checkpoint_buffer_tokens
        )
        tool_tok = breakdown.tool_calls_tokens
        conv_tok = (
            breakdown.user_messages_tokens
            + breakdown.agent_responses_tokens
            + breakdown.system_messages_tokens
        )
        weights = (baseline_tok, tool_tok, conv_tok)
        if sum(weights) > 0:
            base_c, tool_c, conv_c = _allocate_proportional(filled, weights)
        else:
            base_c, tool_c, conv_c = filled, 0, 0
        free_c = max(0, total_cells - (base_c + tool_c + conv_c))
        cells = ("#" * base_c) + ("=" * tool_c) + ("+" * conv_c) + ("." * free_c)
    return "\n".join(cells[i : i + cols] for i in range(0, total_cells, cols))


def _format_tracked_file_list(
    files: Sequence[Any], *, suffix: str = "", limit: int = 6
) -> str:
    shown = files[:limit]
    parts = [
        f"<code>{html.escape(str(f.label))}</code> (~{format_tokens_short(f.est_tokens)}{suffix})"
        for f in shown
    ]
    extra = len(files) - len(shown)
    if extra > 0:
        parts.append(f"(+{extra} more)")
    return ", ".join(parts)


def _format_context_tracked_section(breakdown: ContextBreakdown) -> list[str]:
    items: list[str] = []
    if breakdown.rule_files:
        items.append(
            f"  • <b>Rules:</b> {_format_tracked_file_list(breakdown.rule_files)}"
        )
    if breakdown.workspace_files:
        items.append(
            f"  • <b>Workspace:</b> {_format_tracked_file_list(breakdown.workspace_files, suffix=', on-demand')}"
        )
    if breakdown.artifact_files:
        items.append(
            f"  • <b>Artifacts:</b> {_format_tracked_file_list(breakdown.artifact_files)}"
        )
    if breakdown.skills_count > 0:
        s_word = "skill" if breakdown.skills_count == 1 else "skills"
        items.append(
            f"  • <b>Skills:</b> {breakdown.skills_count} {s_word} available (on-demand)"
        )
    if breakdown.mcp_servers:
        shown_mcp = breakdown.mcp_servers[:8]
        mcp_str = ", ".join(f"<code>{html.escape(n)}</code>" for n in shown_mcp)
        extra_mcp = len(breakdown.mcp_servers) - len(shown_mcp)
        if extra_mcp > 0:
            mcp_str += f" (+{extra_mcp} more)"
        items.append(f"  • <b>MCP servers:</b> {mcp_str}")
    if not items:
        return []
    return ["", "<b>Tracked files</b>", *items]


def format_context_html(
    breakdown: ContextBreakdown,
    *,
    label: str,
    model_label: str,
    session_billed_tokens: int | None = None,
    now: datetime | None = None,
) -> str:
    """Render a Telegram HTML context-window breakdown modeled after `agy /context`."""
    conv_id = breakdown.conversation_id
    id_part = (
        f" · <code>{html.escape(conv_id[:8])}</code>"
        if conv_id
        else " · <i>no active session</i>"
    )
    lines = [
        f"<b>🧠 Context — {html.escape(label)}</b>",
        f"<b>Model:</b> {html.escape(model_label)}{id_part}",
    ]

    size = breakdown.size
    size_prefix = "~" if breakdown.size_estimated else ""
    if conv_id is None:
        lines.extend(["", "No active conversation in this topic yet."])
        if size is not None and size > 0:
            lines.append(
                f"<b>Window limit:</b> {size_prefix}{format_tokens_short(size)}"
            )
        if breakdown.auto_compact_ceiling is not None:
            lines.append(
                f"<i>Auto-compacts around ~{format_tokens_short(breakdown.auto_compact_ceiling)}</i>"
            )
        lines.extend(_format_context_tracked_section(breakdown))
        lines.extend(["", "<i>Commands: /compact · /new · /status · /cost topic</i>"])
        return "\n".join(lines)

    if size is not None and size > 0:
        lines.extend(["", f"<pre>{render_context_grid(breakdown)}</pre>"])
    else:
        lines.append("")

    live_suffix = " · 🟡 live" if breakdown.turn_busy else ""
    if breakdown.just_compacted:
        lim_part = (
            f" · {size_prefix}{format_tokens_short(size)} limit"
            if size is not None and size > 0
            else ""
        )
        lines.append(
            f"<b>Active:</b> <i>compacted — exact count updates on next turn</i>{lim_part}{live_suffix}"
        )
    elif breakdown.used is not None and size is not None and size > 0:
        pct_str = _fmt_context_pct(breakdown.used, size)
        free_str = format_tokens_short(breakdown.free or 0)
        lines.append(
            f"<b>Active:</b> <b>{format_tokens_short(breakdown.used)} / {size_prefix}{format_tokens_short(size)}</b> "
            f"({pct_str}) · <i>{free_str} free</i>{live_suffix}"
        )
    elif breakdown.used is not None:
        lines.append(
            f"<b>Active:</b> <b>{format_tokens_short(breakdown.used)} tokens</b>{live_suffix}"
        )
    else:
        lines.append(f"<b>Active:</b> <i>no usage data recorded yet</i>{live_suffix}")

    if breakdown.auto_compact_ceiling is not None:
        ceil = breakdown.auto_compact_ceiling
        if breakdown.used is not None and not breakdown.just_compacted:
            if breakdown.used >= ceil:
                lines.append(
                    f"<i>At/near ~{format_tokens_short(ceil)} auto-compact ceiling</i>"
                )
            else:
                lines.append(
                    f"<i>Auto-compacts around ~{format_tokens_short(ceil)} "
                    f"({breakdown.used / ceil * 100:.0f}% of ceiling)</i>"
                )
        else:
            lines.append(f"<i>Auto-compacts around ~{format_tokens_short(ceil)}</i>")

    def _row(glyph: str, name: str, tok: int, *, approx: bool = True, detail: str = "") -> str:
        prefix = "~" if approx else ""
        pct = _fmt_context_pct(tok, size)
        pct_part = f" ({pct})" if pct else ""
        detail_part = f" · {detail}" if detail else ""
        return f"  • <code>{glyph}</code> <b>{name}:</b> {prefix}{format_tokens_short(tok)}{pct_part}{detail_part}"

    bd_lines: list[str] = []
    if breakdown.just_compacted:
        if breakdown.rules_tokens > 0:
            bd_lines.append(_row("#", "Rules", breakdown.rules_tokens))
        if breakdown.checkpoint_buffer_tokens > 0:
            bd_lines.append(_row("#", "Checkpoint summary", breakdown.checkpoint_buffer_tokens))
    elif breakdown.used is not None:
        if breakdown.has_transcript_breakdown:
            bd_lines.append(_row("#", "System, tools &amp; skills", breakdown.system_and_tools_tokens))
            if breakdown.rules_tokens > 0:
                bd_lines.append(_row("#", "Rules", breakdown.rules_tokens))
            if breakdown.checkpoint_buffer_tokens > 0:
                bd_lines.append(_row("#", "Checkpoint summary", breakdown.checkpoint_buffer_tokens))
            t_lbl = "1 call" if breakdown.tool_calls_count == 1 else f"{breakdown.tool_calls_count} calls"
            a_lbl = "1 step" if breakdown.agent_responses_count == 1 else f"{breakdown.agent_responses_count} steps"
            u_lbl = "1 msg" if breakdown.user_messages_count == 1 else f"{breakdown.user_messages_count} msgs"
            bd_lines.append(_row("=", "Tool calls &amp; outputs", breakdown.tool_calls_tokens, detail=t_lbl))
            bd_lines.append(_row("+", "Agent responses", breakdown.agent_responses_tokens, detail=a_lbl))
            bd_lines.append(_row("+", "User messages", breakdown.user_messages_tokens, detail=u_lbl))
            if breakdown.system_messages_count > 0:
                s_lbl = "1 msg" if breakdown.system_messages_count == 1 else f"{breakdown.system_messages_count} msgs"
                bd_lines.append(_row("+", "System messages", breakdown.system_messages_tokens, detail=s_lbl))
        else:
            bd_lines.append(_row("#", "System, tools &amp; context", breakdown.system_and_tools_tokens))
            if breakdown.rules_tokens > 0:
                bd_lines.append(_row("#", "Rules", breakdown.rules_tokens))
        if breakdown.free is not None:
            bd_lines.append(_row(".", "Free space", breakdown.free, approx=False))

    if bd_lines:
        lines.extend(["", "<b>Token breakdown</b>", *bd_lines])

    lines.extend(["", "<b>Checkpoints</b>"])
    ref = now if now is not None else datetime.now().astimezone()
    tz = ref.tzinfo or timezone.utc
    if breakdown.checkpoint_count > 0:
        cp_word = "compaction" if breakdown.checkpoint_count == 1 else "compactions"
        cp_parts = [f"{breakdown.checkpoint_count} {cp_word}"]
        if breakdown.last_checkpoint_at:
            dt = _parse_iso_utc(breakdown.last_checkpoint_at)
            if dt is not None:
                cp_parts.append(f"last {dt.astimezone(tz).strftime('%b %d %H:%M')}")
        if breakdown.last_checkpoint_summary_tokens:
            cp_parts.append(f"~{format_tokens_short(breakdown.last_checkpoint_summary_tokens)} summary")
        if breakdown.just_compacted:
            cp_parts.append("0 turns since")
        else:
            u_word = "msg" if breakdown.user_messages_count == 1 else "msgs"
            s_word = "step" if breakdown.steps_since_checkpoint == 1 else "steps"
            cp_parts.append(
                f"{breakdown.user_messages_count} {u_word} / {breakdown.steps_since_checkpoint} {s_word} since"
            )
        lines.append(f"  • {' · '.join(cp_parts)}")
    else:
        u_word = "msg" if breakdown.user_messages_count == 1 else "msgs"
        s_word = "step" if breakdown.steps_since_checkpoint == 1 else "steps"
        lines.append(
            f"  • None yet ({breakdown.user_messages_count} {u_word} / {breakdown.steps_since_checkpoint} {s_word} in session)"
        )

    lines.extend(_format_context_tracked_section(breakdown))

    if (
        session_billed_tokens is not None
        and breakdown.used is not None
        and session_billed_tokens > breakdown.used
    ):
        lines.extend(
            [
                "",
                f"<i>Session cumulative billed: {format_tokens_short(session_billed_tokens)} tok "
                f"(across all steps; see /cost topic)</i>",
            ]
        )

    source_labels = {
        "acp_live": "ACP",
        "acp_cached": "ACP",
        "transcript": "transcript",
    }
    footer_notes: list[str] = []
    if breakdown.has_transcript_breakdown and breakdown.used_source in source_labels:
        footer_notes.append(
            f"<i>Total is exact from {source_labels[breakdown.used_source]}; category split is estimated from transcript.</i>"
        )
    elif breakdown.used is not None and not breakdown.has_transcript_breakdown and not breakdown.just_compacted:
        footer_notes.append(
            f"<i>Transcript unavailable — showing {source_labels.get(breakdown.used_source, 'ACP')} total only.</i>"
        )
    footer_notes.append("<i>Commands: /compact · /new · /status · /cost topic</i>")
    lines.extend(["", *footer_notes])
    return "\n".join(lines)


def format_status_html(
    *,
    label: str,
    uptime: str,
    cpu_pct: float,
    load_str: str,
    mem_used_gib: float,
    mem_total_gib: float,
    mem_pct: float,
    disks: Sequence[DiskUsage] = (),
    bridge_uptime: str | None = None,
    bridge_pid: int | None = None,
    bridge_rev: str | None = None,
    agy_cli_version: str | None = None,
    acp_status: AcpStatusInfo | None = None,
    update_check_summary: str | None = None,
    pending_restart_summary: str | None = None,
    quota_hold_summary: str | None = None,
    busy_seconds: int | None,
    queue_depth: int,
    active_topics: int,
    model_label: str,
    workspace: str | Path,
    conv_id: str | None,
    context_status: ContextStatusInfo | None = None,
    spend_summary: str | None = None,
) -> str:
    """Render a clean, structured Telegram HTML message for /status."""
    state_badge = (
        f"🟡 Busy ({busy_seconds}s)" if busy_seconds is not None else "🟢 Idle"
    )
    conv_display = f"<code>{html.escape(conv_id)}</code>" if conv_id else "<i>none yet</i>"
    ram_bar = progress_bar(mem_pct, width=8)
    lines = [
        f"<b>📊 Status — {html.escape(label)}</b>",
        "",
        "<b>🖥 System</b>",
        f"  • <b>Uptime:</b> {html.escape(uptime)}",
        f"  • <b>CPU:</b> {cpu_pct:.0f}% (load <code>{html.escape(load_str)}</code>)",
        f"  • <b>RAM:</b> <code>{ram_bar}</code> {mem_used_gib:.1f}/{mem_total_gib:.1f} GiB ({mem_pct:.0f}%)",
    ]
    if disks:
        lines.append("  • <b>Storage:</b>")
        for disk in disks:
            disk_bar = progress_bar(disk.pct, width=8)
            pair = _format_storage_pair(disk.used_bytes, disk.total_bytes)
            lines.append(
                f"    <code>{html.escape(disk.mountpoint)}</code>: "
                f"<code>{disk_bar}</code> {pair} ({disk.pct:.0f}%)"
            )

    has_bridge_section = any(
        val is not None
        for val in (
            bridge_uptime,
            bridge_pid,
            bridge_rev,
            agy_cli_version,
            acp_status,
            update_check_summary,
            pending_restart_summary,
        )
    )
    if has_bridge_section:
        lines.extend(["", "<b>🤖 Bridge &amp; agy</b>"])
        bridge_parts: list[str] = []
        if bridge_uptime:
            bridge_parts.append(f"up {html.escape(bridge_uptime)}")
        if bridge_rev:
            bridge_parts.append(f"rev <code>{html.escape(bridge_rev)}</code>")
        if bridge_pid is not None:
            bridge_parts.append(f"PID <code>{bridge_pid}</code>")
        if bridge_parts:
            lines.append(f"  • <b>Bridge:</b> {' · '.join(bridge_parts)}")
        if agy_cli_version is not None or acp_status is not None:
            cli_html = (
                f"<code>{html.escape(agy_cli_version)}</code>"
                if agy_cli_version
                else "<i>unknown</i>"
            )
            lines.append(f"  • <b>agy CLI:</b> {cli_html}")
        if acp_status is not None:
            lines.append(
                f"  • <b>agy ACP:</b> {_format_acp_status_line(acp_status, agy_cli_version)}"
            )
        if update_check_summary:
            lines.append(f"  • <b>Updates:</b> {html.escape(update_check_summary)}")
        if pending_restart_summary:
            lines.append(
                f"  • <b>Restart:</b> ⏳ {html.escape(pending_restart_summary)}"
            )

    lines.extend(
        [
            "",
            "<b>💬 Topic</b>",
            f"  • <b>State:</b> {state_badge} · Queue: {queue_depth} · Active: {active_topics}",
            f"  • <b>Model:</b> {html.escape(model_label)}",
            f"  • <b>Workspace:</b> <code>{html.escape(str(workspace))}</code>",
            f"  • <b>Session:</b> {conv_display}",
        ]
    )
    if context_status is not None:
        ctx_line = _format_context_status_line(context_status)
        if ctx_line:
            lines.append(f"  • <b>Context:</b> {ctx_line}")
    if quota_hold_summary:
        lines.append(f"  • <b>Quota hold:</b> ⏸️ {html.escape(quota_hold_summary)}")
    if spend_summary:
        lines.append(f"  • <b>Spend:</b> {html.escape(spend_summary)}")
    return "\n".join(lines)


def _should_omit_reset_line(
    pct: float, reset_iso: str | None, ref: datetime
) -> bool:
    """Suppress reset line when reset_time is missing/empty, or at 100% with past/now reset_time."""
    if not reset_iso or not str(reset_iso).strip():
        return True
    if round(pct) < 100:
        return False
    dt = _parse_iso_utc(reset_iso)
    if dt is None:
        return False
    return int((dt - ref).total_seconds()) <= 0


def format_usage_html(
    usage: dict[str, Any],
    threshold: float,
    now: datetime | None = None,
    spend_footer: str | None = None,
) -> str:
    """Render a clean Telegram HTML summary for /usage (without auto-selection footer)."""
    ref = now if now is not None else datetime.now(timezone.utc)
    lines = ["<b>📈 Model Quota Usage</b>"]
    for grp in usage.get("groups") or []:
        name = str(grp.get("name") or "Unknown")
        five_h = grp.get("five_hour_pct")
        weekly = grp.get("weekly_pct")
        five_disabled = bool(grp.get("five_hour_disabled"))
        week_disabled = bool(grp.get("weekly_disabled"))
        five_reset_iso = grp.get("five_hour_reset")
        week_reset_iso = grp.get("weekly_reset")

        lines.append(f"\n<b>{html.escape(name)}</b>")

        if five_disabled:
            lines.append("  • <b>5h:</b> <i>disabled</i>")
        elif five_h is not None:
            five_warn = " ⚠️" if five_h < threshold else ""
            lines.append(f"  • <b>5h:</b> <b>{five_h:.0f}%</b>{five_warn}")
            lines.append(f"    <code>{progress_bar(five_h)}</code>")
            if not _should_omit_reset_line(five_h, five_reset_iso, ref):
                five_rst = format_relative_reset(five_reset_iso, now=ref)
                lines.append(f"    resets {html.escape(five_rst)}")
        if week_disabled:
            lines.append("  • <b>Weekly:</b> <i>disabled</i>")
        elif weekly is not None:
            week_warn = " ⚠️" if weekly < threshold else ""
            lines.append(f"  • <b>Weekly:</b> <b>{weekly:.0f}%</b>{week_warn}")
            lines.append(f"    <code>{progress_bar(weekly)}</code>")
            if not _should_omit_reset_line(weekly, week_reset_iso, ref):
                week_rst = format_weekly_reset(week_reset_iso, now=ref)
                lines.append(f"    resets {html.escape(week_rst)}")
    if spend_footer:
        lines.append(f"\n💰 {spend_footer}")
    return "\n".join(lines)


_COST_MODEL_DISPLAY_NAMES: dict[str, str] = {
    "gemini-4-neon": "Gemini 4 Neon",
    "gemini-4-hydrogen": "Gemini 4 Hydrogen",
    "gemini-4-carbon": "Gemini 4 Carbon",
    "gemini-helium": "Gemini Helium",
    "claude-opus-5-5": "Claude Opus 5.5",
    "claude-sonnet-5-5": "Claude Sonnet 5.5",
    "claude-haiku-5-5": "Claude Haiku 5.5",
    "claude-opus-5": "Claude Opus 5",
    "claude-sonnet-5": "Claude Sonnet 5",
    "claude-haiku-4-5": "Claude Haiku 4.5",
}


def format_usd(val: float, *, estimated: bool = False) -> str:
    """Format a USD cost value cleanly, prefixing `~` when estimated."""
    num = float(val or 0.0)
    prefix = "~" if estimated else ""
    if num <= 0.0:
        return f"{prefix}$0.00"
    if num < 0.01:
        return f"{prefix}${num:.4f}"
    if num < 1.0:
        return f"{prefix}${num:.3f}"
    return f"{prefix}${num:.2f}"


def format_tokens_short(n: int | float) -> str:
    """Format a token count compactly (e.g. '42.3K', '1.24M', '12.5M')."""
    val = float(n or 0.0)
    if val >= 10_000_000:
        return f"{val / 1_000_000:.1f}M"
    if val >= 1_000_000:
        return f"{val / 1_000_000:.2f}M"
    if val >= 100_000:
        return f"{val / 1_000:.0f}K"
    if val >= 1_000:
        return f"{val / 1_000:.1f}K"
    return str(int(round(val)))


def _format_single_cost_model(key: str) -> str:
    clean = key.strip().lower()
    if clean in _COST_MODEL_DISPLAY_NAMES:
        return _COST_MODEL_DISPLAY_NAMES[clean]
    if not clean:
        return "Unknown"
    parts = clean.split("-")
    out: list[str] = []
    i = 0
    while i < len(parts):
        tok = parts[i]
        if tok.isdigit() and i + 1 < len(parts) and parts[i + 1].isdigit():
            out.append(f"{tok}.{parts[i + 1]}")
            i += 2
            continue
        out.append(tok.upper() if tok in ("gpt", "api") else tok.capitalize())
        i += 1
    return " ".join(out)


def format_cost_model_name(model_key: str | None) -> str:
    """Format canonical cost model keys (including `a+b` pairs) for Telegram display."""
    raw = str(model_key or "").strip()
    if not raw:
        return "Unknown"
    if "+" in raw:
        return " + ".join(_format_single_cost_model(part) for part in raw.split("+") if part.strip())
    return _format_single_cost_model(raw)


def _plural_turns(n: int) -> str:
    return "1 turn" if n == 1 else f"{n} turns"


def format_turn_interval(
    finished_at: float | None,
    duration_s: float | None = None,
    *,
    now: datetime | None = None,
) -> str | None:
    """Format a turn's start–end wall-clock interval from `finished_at` and `duration_s`."""
    if finished_at is None:
        return None
    ref = now if now is not None else datetime.now().astimezone()
    tz = ref.tzinfo
    end_dt = datetime.fromtimestamp(float(finished_at), tz=tz)
    if duration_s is None:
        if end_dt.date() == ref.date():
            return end_dt.strftime("%H:%M:%S")
        return end_dt.strftime("%b %d %H:%M:%S")
    start_dt = datetime.fromtimestamp(
        float(finished_at) - max(0.0, float(duration_s)), tz=tz
    )
    if start_dt.date() == end_dt.date():
        if end_dt.date() == ref.date():
            return f"{start_dt.strftime('%H:%M:%S')}–{end_dt.strftime('%H:%M:%S')}"
        return f"{start_dt.strftime('%b %d %H:%M:%S')}–{end_dt.strftime('%H:%M:%S')}"
    return f"{start_dt.strftime('%b %d %H:%M:%S')}–{end_dt.strftime('%b %d %H:%M:%S')}"


def _format_turn_duration(seconds: float) -> str:
    """Format turn duration concisely with second precision under 1 hour (e.g. '16s', '2m 42s')."""
    secs = max(0, int(round(seconds)))
    if secs < 60:
        return f"{secs}s"
    if secs < 3600:
        mins, rem = divmod(secs, 60)
        return f"{mins}m {rem}s" if rem else f"{mins}m"
    return format_duration_str(secs)


def format_turn_spend_inline(
    turn: dict[str, Any], *, now: datetime | None = None
) -> str:
    """Format a single turn's spend record into one compact human-readable line."""
    estimated = bool(turn.get("estimated"))
    tot_usd = turn.get("total_usd")
    min_usd = turn.get("min_usd")
    max_usd = turn.get("max_usd")
    if tot_usd is None:
        usd_str = "n/a"
    else:
        usd_str = format_usd(float(tot_usd), estimated=estimated)
        if (
            estimated
            and min_usd is not None
            and max_usd is not None
            and float(max_usd) > float(min_usd) + 1e-6
        ):
            usd_str = f"{usd_str} ({format_usd(float(min_usd))}–{format_usd(float(max_usd))})"

    meta_parts: list[str] = []
    interval = format_turn_interval(
        turn.get("finished_at"), turn.get("duration_s"), now=now
    )
    if interval:
        meta_parts.append(interval)
    dur = turn.get("duration_s")
    if dur is not None:
        meta_parts.append(_format_turn_duration(float(dur)))
    tot_tok = turn.get("total_tokens")
    if tot_tok is not None:
        meta_parts.append(f"{format_tokens_short(tot_tok)} tok")

    by_model = turn.get("by_model")
    if isinstance(by_model, list) and len(by_model) > 1:
        split = " + ".join(
            f"{format_cost_model_name(m.get('model'))} {format_usd(float(m.get('total_usd') or 0.0))}"
            for m in by_model
            if isinstance(m, dict)
        )
        prefix = " · ".join(meta_parts)
        return f"{usd_str} ({prefix} — {split})" if prefix else f"{usd_str} ({split})"

    if isinstance(by_model, list) and len(by_model) == 1 and isinstance(by_model[0], dict):
        meta_parts.append(format_cost_model_name(by_model[0].get("model")))
    else:
        fallback_m = turn.get("pricing_model") or turn.get("model")
        if fallback_m:
            meta_parts.append(format_cost_model_name(str(fallback_m)))

    if not meta_parts:
        return usd_str
    return f"{usd_str} ({' · '.join(meta_parts)})"


def format_cost_html(
    *,
    title: str,
    summary: dict[str, Any],
    topic_label: str,
    subtitle: str | None = None,
    session_summary: dict[str, Any] | None = None,
    last_turn: dict[str, Any] | None = None,
    show_by_topic: bool = True,
    now: datetime | None = None,
) -> str:
    """Render a Telegram HTML report for `/cost` with consistent window scope."""
    lines = [f"<b>💰 Estimated API Cost — {html.escape(title)}</b>"]
    if subtitle:
        lines.append(f"<i>{html.escape(subtitle)}</i>")
    turns = int(summary.get("turns") or 0)
    if turns == 0:
        lines.append("\n<i>No tracked turns in this window yet.</i>")
    else:
        est = bool(summary.get("any_estimated"))
        tot_usd = float(summary.get("total_usd") or 0.0)
        min_usd = float(summary.get("min_usd") or 0.0)
        max_usd = float(summary.get("max_usd") or 0.0)
        tok_str = format_tokens_short(summary.get("total_tokens") or 0)
        range_suffix = (
            f" (range {format_usd(min_usd)}–{format_usd(max_usd)})"
            if est and max_usd > min_usd + 1e-6
            else ""
        )
        lines.append(
            f"\n<b>Total:</b> {format_usd(tot_usd, estimated=est)} "
            f"({_plural_turns(turns)} · {tok_str} tok){range_suffix}"
        )
        in_usd = format_usd(float(summary.get("input_usd") or 0.0))
        cache_usd = format_usd(float(summary.get("cache_read_usd") or 0.0))
        out_usd = format_usd(float(summary.get("output_usd") or 0.0))
        think_val = float(summary.get("thinking_usd") or 0.0)
        think_suffix = f" ({format_usd(think_val)} think)" if think_val > 0 else ""
        lines.append(
            f"  • <b>Breakdown:</b> {in_usd} in · {cache_usd} cache · {out_usd} out{think_suffix}"
        )

        by_topic = summary.get("by_topic") or []
        if show_by_topic and by_topic:
            lines.append("\n<b>By topic</b>")
            for entry in by_topic[:8]:
                raw_tid = entry.get("thread_id")
                t_lbl = html.escape(
                    resolve_topic_label(raw_tid, entry.get("label"))
                    if raw_tid is not None
                    else str(entry.get("label") or "Topic")
                )
                t_usd = format_usd(
                    float(entry.get("total_usd") or 0.0),
                    estimated=bool(entry.get("any_estimated")),
                )
                t_turns = int(entry.get("turns") or 0)
                lines.append(f"  • <b>{t_lbl}:</b> {t_usd} ({_plural_turns(t_turns)})")

        by_model = summary.get("by_model") or []
        if by_model:
            lines.append("\n<b>By model</b>")
            for entry in by_model:
                m_lbl = html.escape(format_cost_model_name(entry.get("model")))
                m_est = bool(entry.get("any_estimated"))
                m_usd = float(entry.get("total_usd") or 0.0)
                m_min = float(entry.get("min_usd") or 0.0)
                m_max = float(entry.get("max_usd") or 0.0)
                m_turns = int(entry.get("turns") or 0)
                m_tok = format_tokens_short(entry.get("total_tokens") or 0)
                m_range = (
                    f", range {format_usd(m_min)}–{format_usd(m_max)}"
                    if m_est and m_max > m_min + 1e-6
                    else ""
                )
                lines.append(
                    f"  • <b>{m_lbl}:</b> {format_usd(m_usd, estimated=m_est)} "
                    f"({_plural_turns(m_turns)} · {m_tok} tok{m_range})"
                )

    has_session = bool(session_summary and int(session_summary.get("turns") or 0) > 0)
    if has_session or last_turn is not None:
        lines.append(f"\n<b>💬 This topic ({html.escape(topic_label)})</b>")
        if has_session and session_summary is not None:
            s_turns = int(session_summary.get("turns") or 0)
            s_usd = format_usd(
                float(session_summary.get("total_usd") or 0.0),
                estimated=bool(session_summary.get("any_estimated")),
            )
            s_tok = format_tokens_short(session_summary.get("total_tokens") or 0)
            lines.append(
                f"  • <b>Session:</b> {s_usd} ({_plural_turns(s_turns)} · {s_tok} tok)"
            )
        if last_turn is not None:
            lines.append(
                f"  • <b>Last turn:</b> {html.escape(format_turn_spend_inline(last_turn, now=now))}"
            )

    lines.append(
        "\n<i>Views: /cost cycle · /cost 24h · /cost 7d · /cost 30d · /cost topic · /cost all</i>\n"
        "<i>Tip: reply /cost to any message for that turn's cost</i>"
    )
    return "\n".join(lines)


def _format_cost_ref_sender(sender: str | None) -> str:
    s = (sender or "").strip()
    if s == SENDER_USER:
        return "you"
    if s in (SENDER_BOT, SENDER_BOT_IPC):
        return "bot"
    if s == SENDER_USER_COMMAND:
        return "command"
    return s or "message"


def format_turn_cost_html(
    *,
    turn: dict[str, Any],
    topic_label: str,
    message_ref: dict[str, Any] | None = None,
    match_source: str = "exact",
    now: datetime | None = None,
) -> str:
    """Render a Telegram HTML cost report for a single turn."""
    lines = [f"<b>💰 Turn Cost — {html.escape(topic_label)}</b>"]
    if message_ref is not None and message_ref.get("message_id") is not None:
        mid = int(message_ref["message_id"])
        sender_lbl = html.escape(_format_cost_ref_sender(message_ref.get("sender")))
        raw_prev = " ".join(str(message_ref.get("preview") or "").split())
        if len(raw_prev) > 70:
            raw_prev = raw_prev[:69].rstrip() + "…"
        if raw_prev:
            lines.append(
                f"<i>Re: #{mid} ({sender_lbl}): &quot;{html.escape(raw_prev)}&quot;</i>"
            )
        else:
            lines.append(f"<i>Re: #{mid} ({sender_lbl})</i>")

    est = bool(turn.get("estimated"))
    tot_usd = turn.get("total_usd")
    min_usd = turn.get("min_usd")
    max_usd = turn.get("max_usd")
    if tot_usd is None:
        usd_str = "n/a"
        range_suffix = ""
    else:
        usd_str = format_usd(float(tot_usd), estimated=est)
        range_suffix = (
            f" (range {format_usd(float(min_usd))}–{format_usd(float(max_usd))})"
            if (
                est
                and min_usd is not None
                and max_usd is not None
                and float(max_usd) > float(min_usd) + 1e-6
            )
            else ""
        )
    tot_tok = turn.get("total_tokens")
    tok_suffix = f" ({format_tokens_short(tot_tok)} tok)" if tot_tok is not None else ""
    lines.append(f"\n<b>Total:</b> {usd_str}{tok_suffix}{range_suffix}")

    if any(
        turn.get(k) is not None for k in ("input_usd", "cache_read_usd", "output_usd")
    ):
        in_usd = format_usd(float(turn.get("input_usd") or 0.0))
        cache_usd = format_usd(float(turn.get("cache_read_usd") or 0.0))
        out_usd = format_usd(float(turn.get("output_usd") or 0.0))
        think_val = float(turn.get("thinking_usd") or 0.0)
        think_suffix = f" ({format_usd(think_val)} think)" if think_val > 0 else ""
        lines.append(
            f"  • <b>Breakdown:</b> {in_usd} in · {cache_usd} cache · {out_usd} out{think_suffix}"
        )

    if any(
        turn.get(k) is not None
        for k in ("input_tokens", "cache_read_tokens", "output_tokens")
    ):
        in_tok = format_tokens_short(turn.get("input_tokens") or 0)
        cache_tok = format_tokens_short(turn.get("cache_read_tokens") or 0)
        out_tok = format_tokens_short(turn.get("output_tokens") or 0)
        think_tok_val = int(turn.get("thinking_tokens") or 0)
        think_tok_suffix = (
            f" ({format_tokens_short(think_tok_val)} think)" if think_tok_val > 0 else ""
        )
        lines.append(
            f"  • <b>Tokens:</b> {in_tok} in · {cache_tok} cache · {out_tok} out{think_tok_suffix}"
        )

    interval = format_turn_interval(
        turn.get("finished_at"), turn.get("duration_s"), now=now
    )
    dur = turn.get("duration_s")
    if interval and dur is not None:
        lines.append(
            f"  • <b>When:</b> {html.escape(interval)} ({html.escape(_format_turn_duration(float(dur)))})"
        )
    elif interval:
        lines.append(f"  • <b>When:</b> {html.escape(interval)}")
    elif dur is not None:
        lines.append(
            f"  • <b>When:</b> {html.escape(_format_turn_duration(float(dur)))}"
        )

    by_model = turn.get("by_model") or []
    kind_str = html.escape(str(turn.get("kind") or "prompt"))
    status_str = html.escape(str(turn.get("status") or "UNKNOWN"))
    turn_meta = f"{kind_str} · {status_str}"
    if not by_model:
        fallback_m = turn.get("pricing_model") or turn.get("model")
        if fallback_m:
            turn_meta += f" · {html.escape(format_cost_model_name(str(fallback_m)))}"
    lines.append(f"  • <b>Turn:</b> {turn_meta}")

    if isinstance(by_model, list) and by_model:
        lines.append("\n<b>By model</b>")
        for entry in by_model:
            if not isinstance(entry, dict):
                continue
            m_lbl = html.escape(format_cost_model_name(entry.get("model")))
            m_usd = format_usd(float(entry.get("total_usd") or 0.0))
            m_tok = format_tokens_short(entry.get("total") or entry.get("total_tokens") or 0)
            steps = int(entry.get("steps") or 0)
            steps_part = (
                f" · {steps} {'step' if steps == 1 else 'steps'}" if steps > 0 else ""
            )
            lines.append(f"  • <b>{m_lbl}:</b> {m_usd} ({m_tok} tok{steps_part})")

    if match_source == "timestamp":
        lines.append(
            "\n<i>Matched by timestamp (recorded before exact message linking)</i>"
        )
    return "\n".join(lines)


def select_default_model_from_usage(
    config: BridgeConfig, usage: dict[str, Any]
) -> tuple[dict[str, Any], str | None]:
    """Choose default or fallback Orchestrator preset based on primary group quota."""
    default_spec = config.preset_spec(config.default_preset)
    fallback_spec = config.preset_spec(config.fallback_preset)
    threshold = config.low_quota_threshold_percent

    for grp in usage.get("groups") or []:
        if grp.get("name", "").casefold() == config.primary_group_name.casefold():
            five_h = grp.get("five_hour_pct")
            weekly = grp.get("weekly_pct")
            low_parts: list[str] = []
            if five_h is not None and not grp.get("five_hour_disabled") and five_h < threshold:
                low_parts.append(f"5h {five_h:.0f}%")
            if weekly is not None and not grp.get("weekly_disabled") and weekly < threshold:
                low_parts.append(f"weekly {weekly:.0f}%")
            if low_parts:
                reason = (
                    f"{grp['name']} quota low ({', '.join(low_parts)} < {threshold:.0f}%)"
                )
                return fallback_spec, reason
            return default_spec, None
    return default_spec, None


def resolve_model_label(
    query: str, models: list[tuple[str, str]]
) -> tuple[str, str] | None:
    """Resolve a user model query (slug, label, or unique token match) to (slug, label)."""
    q = query.strip().casefold()
    if not q:
        return None
    for slug, label in models:
        if slug.casefold() == q or label.casefold() == q:
            return slug, label
    substr_matches = [
        (slug, label)
        for slug, label in models
        if q in slug.casefold() or q in label.casefold()
    ]
    if len(substr_matches) == 1:
        return substr_matches[0]
    tokens = q.split()
    if len(tokens) > 1:
        tok_matches = [
            (slug, label)
            for slug, label in models
            if all(t in f"{slug} {label}".casefold() for t in tokens)
        ]
        if len(tok_matches) == 1:
            return tok_matches[0]
    return None


def find_depleted_quota(
    usage: dict[str, Any],
    model_spec: dict[str, Any] | None = None,
    *,
    depleted_pct_threshold: float = 0.5,
) -> dict[str, Any] | None:
    """Inspect `/usage` group buckets and return the depleted quota group and latest reset."""
    groups = [g for g in (usage.get("groups") or []) if isinstance(g, dict)]
    if not groups:
        return None

    target_group = str((model_spec or {}).get("quota_group") or "").strip().casefold()
    pool: list[dict[str, Any]] = []
    if target_group:
        pool = [
            g
            for g in groups
            if str(g.get("name") or "").strip().casefold() == target_group
        ]
    elif model_spec:
        hint = f"{model_spec.get('model') or ''} {model_spec.get('label') or ''}".casefold()
        raw_label = str(model_spec.get("label") or "").strip().casefold()
        if any(k in hint for k in ("claude", "gpt", "opus", "sonnet")):
            pool = [
                g
                for g in groups
                if "claude" in str(g.get("name") or "").casefold()
                or "gpt" in str(g.get("name") or "").casefold()
            ]
        elif any(k in hint for k in ("gemini", "orchestrator")):
            pool = [g for g in groups if "gemini" in str(g.get("name") or "").casefold()]
        if not pool and raw_label:
            pool = [
                g
                for g in groups
                if raw_label in str(g.get("description") or "").casefold()
            ]
    if not pool:
        pool = groups

    for grp in pool:
        depleted_names: list[str] = []
        valid_resets: list[tuple[float, str]] = []
        for label, pct_k, rst_k, dis_k in (
            ("5h", "five_hour_pct", "five_hour_reset", "five_hour_disabled"),
            ("weekly", "weekly_pct", "weekly_reset", "weekly_disabled"),
        ):
            if grp.get(dis_k):
                continue
            pct = grp.get(pct_k)
            if pct is None or float(pct) > depleted_pct_threshold:
                continue
            depleted_names.append(label)
            raw_iso = grp.get(rst_k)
            dt = _parse_iso_utc(str(raw_iso) if raw_iso else None)
            if dt is not None and dt.year > 1970:
                valid_resets.append((dt.timestamp(), str(raw_iso)))
        if depleted_names:
            chosen_ts: float | None = None
            chosen_iso: str | None = None
            if valid_resets:
                chosen_ts, chosen_iso = max(valid_resets, key=lambda pair: pair[0])
            return {
                "group": str(grp.get("name") or "Unknown"),
                "buckets": depleted_names,
                "reset_iso": chosen_iso,
                "reset_ts": chosen_ts,
            }
    return None


_STALE_MODEL_ERROR_RE = re.compile(
    r"(?:unknown model (?:id|key)\b|model not found\b|failed to construct executor\b)",
    re.IGNORECASE,
)
_INLINE_RUNTIME_ERROR_RE = re.compile(
    r"^⚠\uFE0F?\s+(?:failed to construct executor:|agent executor error:|(?:NOT_FOUND|INTERNAL|UNAVAILABLE)\s*\(code\s*\d+\):)",
    re.IGNORECASE,
)


def is_stale_model_error_text(text: str | None) -> bool:
    """Return True if an error indicates missing/stale model keys in `agy acp`."""
    return bool(text and _STALE_MODEL_ERROR_RE.search(text))


def extract_inline_runtime_error(
    final_text: str | None,
    *,
    delivered_mid_turn_count: int = 0,
) -> str | None:
    """Detect short `⚠ ...` runtime error banners emitted inside response text."""
    if not final_text or delivered_mid_turn_count > 0:
        return None
    stripped = final_text.strip()
    if not stripped.startswith("⚠") or len(stripped) > 500 or stripped.count("\n") > 2:
        return None
    if _STALE_MODEL_ERROR_RE.search(stripped) or _INLINE_RUNTIME_ERROR_RE.match(stripped):
        return stripped
    return None


def format_turn_error_markdown(status: str, error: str) -> str:
    """Format a failed turn error banner with an actionable user recovery hint."""
    raw = (error or "").strip()
    clean_error = re.sub(r"^⚠\uFE0F?\s*", "", raw).strip() or raw or "unknown error"
    msg = f"❌ agy failed ({status}):\n{clean_error}"
    lower = clean_error.lower()
    if is_stale_model_error_text(clean_error):
        hint = (
            "💡 The shared `agy` process may have a stale model list (or this model was renamed/removed). "
            "Try resending your message, switching models with /model, or running /restart."
        )
    elif any(tok in lower for tok in ("agy acp", "timed out", "stdout closed", "exited (")):
        hint = "💡 If this keeps happening, run /restart to reset the bridge and `agy` service."
    elif re.search(r"(?:NOT_FOUND|INTERNAL|UNAVAILABLE)\s*\(code\s*\d+\)", clean_error, re.IGNORECASE):
        hint = "💡 This looks like a transient backend error — try resending your message (or run /restart if it persists)."
    else:
        return msg
    return f"{msg}\n\n{hint}"


def format_pending_reactions_context(reactions: Sequence[dict[str, Any]]) -> str:
    """Format buffered emoji reaction additions/removals as bracketed prompt context."""
    if not reactions:
        return ""
    grouped: dict[int, dict[str, Any]] = {}
    for item in reactions:
        raw_mid = item.get("message_id")
        if raw_mid is None:
            continue
        mid = int(raw_mid)
        emoji = str(item.get("emoji") or "")
        action = str(item.get("action") or "")
        if not emoji or action not in ("added", "removed"):
            continue
        bucket = grouped.get(mid)
        if bucket is None:
            bucket = {
                "sender": None,
                "preview": None,
                "added": [],
                "removed": [],
            }
            grouped[mid] = bucket
        raw_sender = item.get("sender")
        if raw_sender is not None and not bucket["sender"]:
            bucket["sender"] = str(raw_sender)
        raw_preview = item.get("preview")
        if raw_preview is not None and bucket["preview"] is None:
            bucket["preview"] = str(raw_preview)
        target = bucket[action]
        if emoji not in target:
            target.append(emoji)

    lines: list[str] = []
    for mid, bucket in grouped.items():
        added: list[str] = bucket["added"]
        removed: list[str] = bucket["removed"]
        sender: str | None = bucket["sender"]
        preview: str = bucket["preview"] if bucket["preview"] is not None else ""
        if sender is not None:
            if added and removed:
                lines.append(
                    f'[User changed reaction on {sender} message (#{mid}) '
                    f'(removed {" ".join(removed)}, added {" ".join(added)}): "{preview}"]'
                )
            elif added:
                lines.append(
                    f'[User reacted with {" ".join(added)} to {sender} message (#{mid}): "{preview}"]'
                )
            elif removed:
                lines.append(
                    f'[User removed {" ".join(removed)} reaction from {sender} message (#{mid}): "{preview}"]'
                )
        else:
            if added and removed:
                lines.append(
                    f'[User changed reaction on unrecorded message #{mid} '
                    f'(removed {" ".join(removed)}, added {" ".join(added)}; '
                    f'message content not in bridge log — do not assume which message it was)]'
                )
            elif added:
                lines.append(
                    f'[User reacted with {" ".join(added)} to unrecorded message #{mid} '
                    f'(message content not in bridge log — do not assume which message it was)]'
                )
            elif removed:
                lines.append(
                    f'[User removed {" ".join(removed)} reaction from unrecorded message #{mid} '
                    f'(message content not in bridge log — do not assume which message it was)]'
                )
    return "\n".join(lines)
