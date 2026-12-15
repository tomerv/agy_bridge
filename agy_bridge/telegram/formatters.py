"""Formatting helpers and quota/model selection logic for Telegram replies."""

from __future__ import annotations

import html
import re
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from agy_bridge.core.config import BridgeConfig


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
    quota_hold_summary: str | None = None,
    busy_seconds: int | None,
    queue_depth: int,
    active_topics: int,
    model_label: str,
    workspace: str | Path,
    conv_id: str | None,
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
    if quota_hold_summary:
        lines.append(f"  • <b>Quota hold:</b> ⏸️ {html.escape(quota_hold_summary)}")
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
    usage: dict[str, Any], threshold: float, now: datetime | None = None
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
