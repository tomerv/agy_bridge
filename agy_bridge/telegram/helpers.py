"""Telegram formatting, chunking, and python-telegram-bot safe dispatch helpers."""

from __future__ import annotations

import asyncio
import html
import json
import logging
import os
import re
import time
import unicodedata
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

os.environ.setdefault("PTB_TIMEDELTA", "1")

from telegram import Bot, ForumTopic, InlineKeyboardMarkup, Message
from telegram.error import BadRequest, NetworkError, RetryAfter

LOGGER = logging.getLogger("agy-bridge.telegram")

_CHAT_RETRY_UNTIL: dict[int, float] = {}

DEFAULT_MAX_NETWORK_RETRIES = 3
NON_CRITICAL_MAX_NETWORK_RETRIES = 1
NETWORK_RETRY_BASE_DELAY = 0.5

PHOTO_EXTENSIONS = {".png", ".jpg", ".jpeg", ".webp"}
AUDIO_EXTENSIONS = {".mp3", ".m4a"}
MAX_PHOTO_BYTES = 10 * 1024 * 1024
MAX_BOT_FILE_BYTES = 50 * 1024 * 1024
TELEGRAM_SAFE_TEXT_LEN = 3900

_MULTI_CODE_RE = re.compile(r"(?<!`)(`{2,})(?!`)([^\n]+?)(?<!`)\1(?!`)")
_SINGLE_CODE_RE = re.compile(r"`([^`\n]+)`")
_UNWRAP_SINGLE_CODE_RE = re.compile(r"^`([^`]+)`$")
_ESCAPE_RE = re.compile(r"\\([*_~`\[\]\\|>-])")
_LINK_RE = re.compile(r"\[([^\]]+)\]\(((?:[^\s()]+|\([^\s()]*\))+)\)")
_BARE_URL_RE = re.compile(r"(?<!\w)(https?://[^\s<>]+)")

_FENCE_OPEN_RE = re.compile(r"^\s{0,3}(`{3,}|~{3,})(.*)$")
_TASK_ITEM_RE = re.compile(r"^(\s*)[-*+]\s+\[([ xX])\]\s+(.*)$")
_BULLET_ITEM_RE = re.compile(r"^(\s*)[-*+]\s+(.*)$")
_ORDERED_ITEM_RE = re.compile(r"^(\s*)(\d+)\.\s+(.*)$")
_BLOCKQUOTE_RE = re.compile(r"^\s{0,3}>\s?(.*)$")


def thread_kwargs(thread_id: int | None) -> dict[str, int]:
    """Omit message_thread_id for #General (None/0/1) as required by Bot API message sends."""
    if thread_id in (None, 0, 1):
        return {}
    return {"message_thread_id": int(thread_id)}


def chat_action_thread_kwargs(thread_id: int | None) -> dict[str, int]:
    """Include message_thread_id=1 for #General on sendChatAction.

    Unlike sendMessage (which rejects message_thread_id=1), Telegram's sendChatAction
    maps non-zero message_thread_id directly to messages.setTyping(top_msg_id=...).
    Omitting it sends top_msg_id=0, which Telegram clients hide inside #General.
    """
    if thread_id is None or int(thread_id) <= 0:
        return {}
    return {"message_thread_id": int(thread_id)}


def _is_delim_ws(ch: str | None) -> bool:
    return ch is None or ch.isspace()


def _is_delim_punct(ch: str | None) -> bool:
    return ch is not None and ch != "\x00" and unicodedata.category(ch)[0] in ("P", "S")


def _render_inline_emphasis(text: str) -> str:
    """Parse nested emphasis/strike/spoiler delimiters into strictly nested Telegram HTML."""
    tokens: list[dict[str, Any]] = []
    n = len(text)
    i = 0
    while i < n:
        ch = text[i]
        if ch in ("*", "_", "~", "|"):
            j = i + 1
            while j < n and text[j] == ch:
                j += 1
            length = j - i
            prev_ch = text[i - 1] if i > 0 else None
            next_ch = text[j] if j < n else None
            prev_ws = _is_delim_ws(prev_ch)
            next_ws = _is_delim_ws(next_ch)
            prev_punct = _is_delim_punct(prev_ch)
            next_punct = _is_delim_punct(next_ch)
            left_flanking = (not next_ws) and ((not next_punct) or prev_ws or prev_punct)
            right_flanking = (not prev_ws) and ((not prev_punct) or next_ws or next_punct)

            if ch == "*":
                can_open = left_flanking
                can_close = right_flanking
            elif ch == "_":
                can_open = left_flanking and (not right_flanking or prev_punct)
                can_close = right_flanking and (not left_flanking or next_punct)
            else:
                can_open = length == 2 and left_flanking
                can_close = length == 2 and right_flanking

            if can_open or can_close:
                tokens.append(
                    {
                        "kind": "delim",
                        "ch": ch,
                        "len": length,
                        "orig_len": length,
                        "can_open": can_open,
                        "can_close": can_close,
                        "active": True,
                        "emit_before": [],
                        "emit_after": [],
                    }
                )
            else:
                tokens.append({"kind": "text", "text": text[i:j]})
            i = j
        else:
            j = i + 1
            while j < n and text[j] not in ("*", "_", "~", "|"):
                j += 1
            tokens.append({"kind": "text", "text": text[i:j]})
            i = j

    for closer_idx, closer in enumerate(tokens):
        if closer["kind"] != "delim" or not closer["can_close"]:
            continue
        ch = closer["ch"]
        while closer["len"] > 0:
            found_idx = -1
            for opener_idx in range(closer_idx - 1, -1, -1):
                opener = tokens[opener_idx]
                if (
                    opener["kind"] != "delim"
                    or not opener["active"]
                    or not opener["can_open"]
                    or opener["len"] <= 0
                    or opener["ch"] != ch
                ):
                    continue
                if ch in ("*", "_"):
                    if (
                        (opener["can_close"] or closer["can_open"])
                        and (opener["orig_len"] + closer["orig_len"]) % 3 == 0
                        and not (
                            opener["orig_len"] % 3 == 0 and closer["orig_len"] % 3 == 0
                        )
                    ):
                        continue
                else:
                    if opener["len"] != 2 or closer["len"] != 2:
                        continue
                found_idx = opener_idx
                break

            if found_idx < 0:
                break

            opener = tokens[found_idx]
            if ch == "~":
                use = 2
                open_tag, close_tag = "<s>", "</s>"
            elif ch == "|":
                use = 2
                open_tag, close_tag = "<tg-spoiler>", "</tg-spoiler>"
            else:
                use = (
                    1
                    if (
                        opener["len"] == 1
                        or closer["len"] == 1
                        or (opener["len"] == 3 and closer["len"] == 3)
                    )
                    else 2
                )
                open_tag, close_tag = ("<i>", "</i>") if use == 1 else ("<b>", "</b>")

            opener["emit_after"].insert(0, open_tag)
            closer["emit_before"].append(close_tag)
            opener["len"] -= use
            closer["len"] -= use

            for k in range(found_idx + 1, closer_idx):
                if tokens[k]["kind"] == "delim":
                    tokens[k]["active"] = False

    parts: list[str] = []
    for tok in tokens:
        if tok["kind"] == "text":
            parts.append(html.escape(tok["text"]))
        else:
            parts.append(
                "".join(tok["emit_before"])
                + html.escape(tok["ch"] * tok["len"])
                + "".join(tok["emit_after"])
            )
    return "".join(parts)


def _restore_placeholders(text: str, placeholders: list[str]) -> str:
    out = text
    for idx in range(len(placeholders) - 1, -1, -1):
        out = out.replace(f"\x00TGPH{idx}\x00", placeholders[idx])
    return out


def _strip_html_tags(raw: str) -> str:
    return re.sub(r"<[^>]+>", "", raw)


def _format_inline(text: str) -> str:
    """Convert 1:1 inline Markdown spans into safe Telegram HTML."""
    placeholders: list[str] = []

    def _stash(snippet: str) -> str:
        idx = len(placeholders)
        placeholders.append(snippet)
        return f"\x00TGPH{idx}\x00"

    def _repl_multi_code(match: re.Match[str]) -> str:
        body = match.group(2)
        if len(body) >= 2 and body.startswith(" ") and body.endswith(" ") and body.strip():
            body = body[1:-1]
        inner_code = _UNWRAP_SINGLE_CODE_RE.match(body)
        if inner_code:
            body = inner_code.group(1)
        return _stash(f"<code>{html.escape(body)}</code>")

    def _repl_single_code(match: re.Match[str]) -> str:
        return _stash(f"<code>{html.escape(match.group(1))}</code>")

    def _repl_escape(match: re.Match[str]) -> str:
        return _stash(html.escape(match.group(1)))

    def _repl_link(match: re.Match[str]) -> str:
        label = match.group(1)
        url = match.group(2)
        low_url = url.lower()
        if low_url.startswith(("https://", "http://", "tg://", "mailto:")):
            safe_label = _render_inline_emphasis(label)
            safe_url = html.escape(url, quote=True)
            return _stash(f'<a href="{safe_url}">{safe_label}</a>')

        if low_url.startswith("file://"):
            exact_ph = re.fullmatch(r"\s*\x00TGPH(\d+)\x00\s*", label)
            if exact_ph:
                snippet = placeholders[int(exact_ph.group(1))]
                if snippet.startswith("<code>") and snippet.endswith("</code>"):
                    return _stash(snippet)
            plain_label = html.unescape(
                _strip_html_tags(_restore_placeholders(label, placeholders))
            )
            return _stash(f"<code>{html.escape(plain_label.strip() or label)}</code>")

        # Non-URL relative links are disallowed in AGENTS.md; leave untouched.
        return match.group(0)

    def _repl_bare_url(match: re.Match[str]) -> str:
        url = match.group(1)
        trailing = ""
        while (url and url[-1] in ".,;:!?") or (
            url.endswith(")") and url.count(")") > url.count("(")
        ):
            trailing = url[-1] + trailing
            url = url[:-1]
        if not url:
            return match.group(0)
        return _stash(html.escape(url)) + trailing

    working = _MULTI_CODE_RE.sub(_repl_multi_code, text)
    working = _SINGLE_CODE_RE.sub(_repl_single_code, working)
    working = _ESCAPE_RE.sub(_repl_escape, working)
    working = _LINK_RE.sub(_repl_link, working)
    working = _BARE_URL_RE.sub(_repl_bare_url, working)

    working = _render_inline_emphasis(working)
    return _restore_placeholders(working, placeholders)


def _format_non_code_line(line: str) -> str:
    tm = _TASK_ITEM_RE.match(line)
    if tm:
        indent, state, body = tm.groups()
        mark = "✅" if state.lower() == "x" else "⬜"
        return f"{indent}{mark} {_format_inline(body)}"

    bm = _BULLET_ITEM_RE.match(line)
    if bm:
        indent, body = bm.groups()
        bullet = "◦" if len(indent) >= 2 else "•"
        return f"{indent}{bullet} {_format_inline(body)}"

    om = _ORDERED_ITEM_RE.match(line)
    if om:
        indent, num, body = om.groups()
        return f"{indent}{num}. {_format_inline(body)}"

    return _format_inline(line)


def markdown_to_telegram_html(text: str) -> str:
    """Convert 1:1 Telegram-supported Markdown (plus bullet/task lists) into HTML."""
    lines = text.replace("\r\n", "\n").replace("\r", "\n").split("\n")
    out: list[str] = []
    i = 0
    n = len(lines)

    while i < n:
        line = lines[i]

        fm = _FENCE_OPEN_RE.match(line)
        if fm:
            fence = fm.group(1)
            raw_info = fm.group(2)
            # Only treat backtick opener as a fence if info string contains no backticks.
            if not (fence.startswith("`") and "`" in raw_info):
                fence_char = fence[0]
                fence_len = len(fence)
                lang_token = raw_info.strip().split()[0] if raw_info.strip() else ""
                close_re = re.compile(
                    rf"^\s{{0,3}}{re.escape(fence_char)}{{{fence_len},}}\s*$"
                )
                code_lines: list[str] = []
                i += 1
                while i < n and not close_re.match(lines[i]):
                    code_lines.append(lines[i])
                    i += 1
                if i < n:
                    i += 1  # consume closing fence
                body = html.escape("\n".join(code_lines))
                if lang_token and re.fullmatch(r"[A-Za-z0-9_+#.-]+", lang_token):
                    out.append(
                        f'<pre><code class="language-{html.escape(lang_token, quote=True)}">{body}</code></pre>'
                    )
                else:
                    out.append(f"<pre><code>{body}</code></pre>")
                continue

        qm = _BLOCKQUOTE_RE.match(line)
        if qm:
            q_lines: list[str] = []
            while i < n:
                sub_m = _BLOCKQUOTE_RE.match(lines[i])
                if not sub_m:
                    break
                inner_line = re.sub(r"^\s*>\s?", "", sub_m.group(1))
                q_lines.append(_format_non_code_line(inner_line) if inner_line else "")
                i += 1
            out.append(f"<blockquote>{chr(10).join(q_lines)}</blockquote>")
            continue

        out.append(_format_non_code_line(line))
        i += 1

    return "\n".join(out)


def _scan_fence_state(text: str) -> tuple[str, str] | None:
    """Return `(fence_str, lang)` if `text` ends inside an unclosed code fence."""
    open_fence: tuple[str, str] | None = None
    for line in text.replace("\r\n", "\n").split("\n"):
        if open_fence is None:
            fm = _FENCE_OPEN_RE.match(line)
            if fm:
                fence = fm.group(1)
                raw_info = fm.group(2)
                if not (fence.startswith("`") and "`" in raw_info):
                    lang = raw_info.strip().split()[0] if raw_info.strip() else ""
                    if lang and not re.fullmatch(r"[A-Za-z0-9_+#.-]+", lang):
                        lang = ""
                    open_fence = (fence, lang)
        else:
            fence_str, _ = open_fence
            if re.match(
                rf"^\s{{0,3}}{re.escape(fence_str[0])}{{{len(fence_str)},}}\s*$",
                line,
            ):
                open_fence = None
    return open_fence


def split_text(text: str, max_len: int = TELEGRAM_SAFE_TEXT_LEN) -> list[str]:
    """Split text into chunks <= max_len, preserving boundaries and open code fences."""
    cleaned = text.strip()
    if not cleaned:
        return []
    if len(cleaned) <= max_len:
        return [cleaned]

    chunks: list[str] = []
    remaining = cleaned
    while len(remaining) > max_len:
        window = remaining[:max_len]
        split_at = -1
        for sep in ("\n\n", "\n", " "):
            pos = window.rfind(sep)
            if pos >= max_len // 3:
                split_at = pos + (0 if sep.startswith("\n") else 1)
                break
        if split_at <= 0:
            split_at = max_len
        chunk = remaining[:split_at].rstrip()
        rest = remaining[split_at:]

        open_fence = _scan_fence_state(chunk)
        if open_fence is not None and max_len >= 20:
            fence_str, lang = open_fence
            closing = f"\n{fence_str}"
            if len(chunk) + len(closing) > max_len:
                tight_limit = max(1, max_len - len(closing))
                tight_win = remaining[:tight_limit]
                tight_split = tight_win.rfind("\n")
                if tight_split >= tight_limit // 3:
                    split_at = tight_split
                else:
                    split_at = tight_limit
                chunk = remaining[:split_at].rstrip()
                rest = remaining[split_at:]
                open_fence = _scan_fence_state(chunk)
            if open_fence is not None:
                fence_str, lang = open_fence
                chunk = f"{chunk}\n{fence_str}"
                reopen = f"{fence_str}{lang}\n"
                rest = reopen + rest.lstrip("\n")
                remaining = rest
                if chunk:
                    chunks.append(chunk)
                continue

        if chunk:
            chunks.append(chunk)
        remaining = rest.lstrip()
    if remaining:
        chunks.append(remaining)
    return chunks


def _retry_after_seconds(raw: Any) -> float:
    secs = float(raw.total_seconds()) if hasattr(raw, "total_seconds") else float(raw)
    clamped = max(0.01, min(secs, 120.0))
    margin = 0.25 if clamped >= 1.0 else 0.02
    return clamped + margin


def record_retry_after(chat_id: int, retry_after: Any) -> float:
    wait = _retry_after_seconds(retry_after)
    cid = int(chat_id)
    until = time.monotonic() + wait
    if until > _CHAT_RETRY_UNTIL.get(cid, 0.0):
        _CHAT_RETRY_UNTIL[cid] = until
    return wait


def remaining_retry_wait(chat_id: int) -> float:
    return max(0.0, _CHAT_RETRY_UNTIL.get(int(chat_id), 0.0) - time.monotonic())


def clear_retry_cooldown(chat_id: int | None = None) -> None:
    if chat_id is None:
        _CHAT_RETRY_UNTIL.clear()
    else:
        _CHAT_RETRY_UNTIL.pop(int(chat_id), None)


async def _sleep(seconds: float) -> None:
    await asyncio.sleep(seconds)


async def _call_with_retry(
    chat_id: int,
    op_name: str,
    call_fn: Callable[[], Awaitable[Any]],
    *,
    retry_on_flood: bool = True,
    max_flood_retries: int = 3,
    max_network_retries: int | None = None,
    html_kwargs: dict[str, Any] | None = None,
    ignore_not_modified: bool = False,
) -> Any:
    """Invoke a Telegram Bot API call with RetryAfter flood control, HTML fallback, and transient network retries."""
    if not retry_on_flood and remaining_retry_wait(chat_id) > 0:
        return None

    effective_network_retries = (
        (
            DEFAULT_MAX_NETWORK_RETRIES
            if retry_on_flood
            else NON_CRITICAL_MAX_NETWORK_RETRIES
        )
        if max_network_retries is None
        else max(0, int(max_network_retries))
    )
    flood_retries = 0
    network_retries = 0
    while True:
        if retry_on_flood:
            wait = remaining_retry_wait(chat_id)
            if wait > 0:
                LOGGER.warning(
                    "Delaying %s for chat %s by %.2fs due to RetryAfter cooldown",
                    op_name,
                    chat_id,
                    wait,
                )
                await asyncio.sleep(wait)
        try:
            return await call_fn()
        except RetryAfter as exc:
            wait = record_retry_after(chat_id, exc.retry_after)
            if not retry_on_flood:
                LOGGER.warning(
                    "Skipping non-critical %s after RetryAfter %.2fs (chat=%s)",
                    op_name,
                    wait,
                    chat_id,
                )
                return None
            if flood_retries >= max_flood_retries:
                raise
            flood_retries += 1
            LOGGER.warning(
                "Telegram RetryAfter on %s (chat=%s); retrying in %.2fs",
                op_name,
                chat_id,
                wait,
            )
            await asyncio.sleep(wait)
        except BadRequest as exc:
            desc = str(exc).lower()
            if ignore_not_modified and "message is not modified" in desc:
                return None
            if (
                html_kwargs is not None
                and html_kwargs.pop("parse_mode", None)
                and "parse entities" in desc
            ):
                LOGGER.warning(
                    "HTML parse rejected on %s; retrying plain text", op_name
                )
                continue
            raise
        except NetworkError as exc:
            # Covers transient httpx transport errors, HTTP 502, and subclass TimedOut.
            # BadRequest (also a NetworkError subclass in PTB) is handled above.
            if network_retries >= effective_network_retries:
                raise
            delay = NETWORK_RETRY_BASE_DELAY * (2**network_retries)
            network_retries += 1
            LOGGER.warning(
                "Transient Telegram %s on %s (chat=%s, retry %d/%d): %s; retrying in %.2fs",
                type(exc).__name__,
                op_name,
                chat_id,
                network_retries,
                effective_network_retries,
                exc,
                delay,
            )
            await _sleep(delay)


async def send_message_safe(
    bot: Bot,
    chat_id: int,
    thread_id: int | None,
    text: str,
    parse_mode: str | None = "HTML",
    reply_markup: InlineKeyboardMarkup | None = None,
    disable_notification: bool = False,
    *,
    retry_on_flood: bool = True,
    max_flood_retries: int = 3,
    max_network_retries: int | None = None,
) -> Message | None:
    """Send a Telegram message with HTML fallback and RetryAfter flood handling."""
    kwargs: dict[str, Any] = {
        "chat_id": int(chat_id),
        "text": text,
        "disable_web_page_preview": True,
        "disable_notification": disable_notification,
        **thread_kwargs(thread_id),
    }
    if parse_mode:
        kwargs["parse_mode"] = parse_mode
    if reply_markup is not None:
        kwargs["reply_markup"] = reply_markup

    return await _call_with_retry(
        chat_id,
        "sendMessage",
        lambda: bot.send_message(**kwargs),
        retry_on_flood=retry_on_flood,
        max_flood_retries=max_flood_retries,
        max_network_retries=max_network_retries,
        html_kwargs=kwargs,
    )


async def edit_message_safe(
    bot: Bot,
    chat_id: int,
    message_id: int,
    text: str,
    parse_mode: str | None = "HTML",
    reply_markup: InlineKeyboardMarkup | None = None,
    *,
    retry_on_flood: bool = True,
    max_flood_retries: int = 3,
    max_network_retries: int | None = None,
) -> Message | bool | None:
    """Edit a Telegram message, handling no-ops, HTML errors, and RetryAfter."""
    kwargs: dict[str, Any] = {
        "chat_id": int(chat_id),
        "message_id": int(message_id),
        "text": text,
        "disable_web_page_preview": True,
    }
    if parse_mode:
        kwargs["parse_mode"] = parse_mode
    if reply_markup is not None:
        kwargs["reply_markup"] = reply_markup

    return await _call_with_retry(
        chat_id,
        "editMessageText",
        lambda: bot.edit_message_text(**kwargs),
        retry_on_flood=retry_on_flood,
        max_flood_retries=max_flood_retries,
        max_network_retries=max_network_retries,
        html_kwargs=kwargs,
        ignore_not_modified=True,
    )


async def create_forum_topic_safe(
    bot: Bot,
    chat_id: int,
    name: str,
    *,
    icon_color: int | None = None,
    icon_custom_emoji_id: str | None = None,
    retry_on_flood: bool = True,
    max_flood_retries: int = 3,
    max_network_retries: int | None = None,
) -> ForumTopic:
    """Create a Telegram forum topic with RetryAfter flood control."""
    clean = name.strip()
    if not clean or len(clean) > 128:
        raise ValueError("Topic name must be 1..128 characters")
    kwargs: dict[str, Any] = {
        "chat_id": int(chat_id),
        "name": clean,
    }
    if icon_color is not None:
        kwargs["icon_color"] = int(icon_color)
    if icon_custom_emoji_id:
        kwargs["icon_custom_emoji_id"] = str(icon_custom_emoji_id)

    return await _call_with_retry(
        chat_id,
        "createForumTopic",
        lambda: bot.create_forum_topic(**kwargs),
        retry_on_flood=retry_on_flood,
        max_flood_retries=max_flood_retries,
        max_network_retries=max_network_retries,
    )


def _normalize_message_ids(message_ids: Sequence[int]) -> list[int]:
    normalized = sorted({int(mid) for mid in message_ids})
    if not normalized or normalized[0] <= 0:
        raise ValueError("At least one positive message_id is required")
    return normalized


async def copy_messages_safe(
    bot: Bot,
    chat_id: int,
    from_chat_id: int,
    message_ids: Sequence[int],
    thread_id: int | None = None,
    *,
    disable_notification: bool = False,
    retry_on_flood: bool = True,
    max_flood_retries: int = 3,
    max_network_retries: int | None = None,
) -> list[int]:
    """Server-side copy of messages in batches of <=100 with RetryAfter handling."""
    ordered = _normalize_message_ids(message_ids)
    copied_ids: list[int] = []
    for idx in range(0, len(ordered), 100):
        batch = ordered[idx : idx + 100]
        kwargs: dict[str, Any] = {
            "chat_id": int(chat_id),
            "from_chat_id": int(from_chat_id),
            "message_ids": batch,
            "disable_notification": disable_notification,
            **thread_kwargs(thread_id),
        }
        res = await _call_with_retry(
            chat_id,
            "copyMessages",
            lambda kw=kwargs: bot.copy_messages(**kw),
            retry_on_flood=retry_on_flood,
            max_flood_retries=max_flood_retries,
            max_network_retries=max_network_retries,
        )
        copied_ids.extend(int(m.message_id) for m in (res or ()))
    return copied_ids


async def delete_messages_safe(
    bot: Bot,
    chat_id: int,
    message_ids: Sequence[int],
    *,
    retry_on_flood: bool = True,
    max_flood_retries: int = 3,
    max_network_retries: int | None = None,
) -> int:
    """Delete messages in batches of <=100 with RetryAfter handling."""
    ordered = _normalize_message_ids(message_ids)
    for idx in range(0, len(ordered), 100):
        batch = ordered[idx : idx + 100]
        kwargs: dict[str, Any] = {
            "chat_id": int(chat_id),
            "message_ids": batch,
        }
        await _call_with_retry(
            chat_id,
            "deleteMessages",
            lambda kw=kwargs: bot.delete_messages(**kw),
            retry_on_flood=retry_on_flood,
            max_flood_retries=max_flood_retries,
            max_network_retries=max_network_retries,
        )
    return len(ordered)


async def _probe_audio_meta(file_path: Path) -> dict[str, Any]:
    """Read duration, title, and artist/performer from an audio file via ffprobe."""
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe",
            "-v",
            "quiet",
            "-print_format",
            "json",
            "-show_format",
            str(file_path),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.DEVNULL,
        )
        stdout_b, _ = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        if proc.returncode != 0 or not stdout_b:
            return {}
        fmt = json.loads(stdout_b.decode("utf-8", errors="replace")).get("format") or {}
    except (FileNotFoundError, OSError, asyncio.TimeoutError, ValueError):
        return {}
    if not isinstance(fmt, dict):
        return {}

    meta: dict[str, Any] = {}
    raw_dur = fmt.get("duration")
    if raw_dur is not None:
        try:
            secs = int(round(float(raw_dur)))
            if secs > 0:
                meta["duration"] = secs
        except (TypeError, ValueError):
            pass
    tags = fmt.get("tags") or {}
    if isinstance(tags, dict):
        lower_tags = {str(k).lower(): str(v).strip() for k, v in tags.items() if v}
        if lower_tags.get("title"):
            meta["title"] = lower_tags["title"]
        performer = lower_tags.get("artist") or lower_tags.get("album_artist")
        if performer:
            meta["performer"] = performer
    return meta


async def send_artifact_safe(
    bot: Bot,
    chat_id: int,
    thread_id: int | None,
    file_path: Path,
    caption: str | None = None,
    disable_notification: bool = False,
    on_sent: Callable[[Message], None] | None = None,
    *,
    max_flood_retries: int = 3,
    max_network_retries: int | None = None,
) -> str:
    """Send an image via send_photo, audio via send_audio, or fallback to send_document."""
    size = file_path.stat().st_size
    if size > MAX_BOT_FILE_BYTES:
        raise ValueError(
            f"{file_path.name} is {size / (1024 * 1024):.1f} MB, exceeding Telegram's 50 MB Bot API limit."
        )

    common_kwargs: dict[str, Any] = {
        "chat_id": int(chat_id),
        "caption": caption[:1024] if caption else None,
        "disable_notification": disable_notification,
        "write_timeout": 120.0,
        "read_timeout": 120.0,
        **thread_kwargs(thread_id),
    }

    async def _send_file(
        method: Callable[..., Awaitable[Message]],
        field: str,
        extra_kwargs: dict[str, Any] | None = None,
    ) -> Message:
        call_kwargs = {**common_kwargs, **(extra_kwargs or {})}

        async def _once() -> Message:
            with file_path.open("rb") as fh:
                return await method(**{field: fh, "filename": file_path.name, **call_kwargs})

        return await _call_with_retry(
            chat_id,
            "artifact send",
            _once,
            retry_on_flood=True,
            max_flood_retries=max_flood_retries,
            max_network_retries=max_network_retries,
        )

    ext = file_path.suffix.lower()
    if ext in PHOTO_EXTENSIONS and size <= MAX_PHOTO_BYTES:
        try:
            sent = await _send_file(bot.send_photo, "photo")
            if on_sent is not None and isinstance(getattr(sent, "message_id", None), int):
                on_sent(sent)
            return "photo"
        except BadRequest as exc:
            LOGGER.info(
                "send_photo returned BadRequest for %s (%s); falling back to send_document",
                file_path.name,
                exc,
            )
    elif ext in AUDIO_EXTENSIONS:
        audio_meta = await _probe_audio_meta(file_path)
        try:
            sent = await _send_file(bot.send_audio, "audio", extra_kwargs=audio_meta)
            if on_sent is not None and isinstance(getattr(sent, "message_id", None), int):
                on_sent(sent)
            return "audio"
        except BadRequest as exc:
            LOGGER.info(
                "send_audio returned BadRequest for %s (%s); falling back to send_document",
                file_path.name,
                exc,
            )

    sent = await _send_file(bot.send_document, "document")
    if on_sent is not None and isinstance(getattr(sent, "message_id", None), int):
        on_sent(sent)
    return "document"


def infer_artifact_kind(path: Path) -> str:
    """Infer Telegram media kind from an outgoing artifact's file extension."""
    ext = path.suffix.lower()
    if ext in PHOTO_EXTENSIONS:
        return "photo"
    if ext in AUDIO_EXTENSIONS:
        return "audio"
    return "document"


def _utf16_offset_map(text: str) -> list[int]:
    """Map each UTF-16 code-unit offset (0..utf16_len) to a Python str index."""
    mapping: list[int] = [0]
    for idx, ch in enumerate(text):
        pos = idx + 1
        if ord(ch) > 0xFFFF:
            mapping.append(pos)
            mapping.append(pos)
        else:
            mapping.append(pos)
    return mapping


def _format_local_datetime(raw: Any) -> str | None:
    """Format a datetime or epoch timestamp in local YYYY-MM-DD HH:MM form."""
    if isinstance(raw, datetime):
        dt = raw.astimezone() if raw.tzinfo else raw.replace(tzinfo=timezone.utc).astimezone()
        return dt.strftime("%Y-%m-%d %H:%M")
    if isinstance(raw, (int, float)) and not isinstance(raw, bool) and raw > 0:
        try:
            return (
                datetime.fromtimestamp(float(raw), tz=timezone.utc)
                .astimezone()
                .strftime("%Y-%m-%d %H:%M")
            )
        except Exception:
            return None
    return None


def _split_outer_ws(s: str) -> tuple[str, str, str]:
    """Split leading whitespace, trimmed core, and trailing whitespace."""
    if not s:
        return "", "", ""
    lstripped = s.lstrip()
    lead = s[: len(s) - len(lstripped)]
    core = lstripped.rstrip()
    trail = lstripped[len(core) :]
    return lead, core, trail


_ENTITY_PRIORITY: dict[str, int] = {
    "blockquote": 10,
    "expandable_blockquote": 10,
    "pre": 20,
    "spoiler": 30,
    "bold": 40,
    "italic": 50,
    "strikethrough": 60,
    "text_link": 70,
    "text_mention": 75,
    "date_time": 80,
    "code": 90,
}

_VERBATIM_ENTITY_TYPES = frozenset({"pre", "code"})
_BLOCK_ENTITY_TYPES = frozenset({"pre", "blockquote", "expandable_blockquote"})


@dataclass
class _EntityNode:
    start: int
    end: int
    etype: str
    entity: Any
    children: list[_EntityNode] = field(default_factory=list)


def _entity_attr(ent: Any, name: str, default: Any = None) -> Any:
    if isinstance(ent, dict):
        return ent.get(name, default)
    return getattr(ent, name, default)


def _render_entity_node(text: str, node: _EntityNode) -> str:
    """Recursively render an entity tree node to Markdown-preserving plain text."""
    if node.etype in _VERBATIM_ENTITY_TYPES:
        inner = text[node.start : node.end]
        if node.etype == "pre":
            code_body = inner.rstrip("\n")
            lang = str(_entity_attr(node.entity, "language", None) or "").strip()
            return f"```{lang}\n{code_body}\n```" if lang else f"```\n{code_body}\n```"
        max_run = 0
        cur_run = 0
        for ch in inner:
            if ch == "`":
                cur_run += 1
                if cur_run > max_run:
                    max_run = cur_run
            else:
                cur_run = 0
        ticks = "`" * (max_run + 1)
        if max_run > 0 and (inner.startswith("`") or inner.endswith("`")):
            return f"{ticks} {inner} {ticks}"
        return f"{ticks}{inner}{ticks}"

    parts: list[str] = []
    cursor = node.start
    for child in node.children:
        if child.start > cursor:
            parts.append(text[cursor : child.start])
        rendered_child = _render_entity_node(text, child)
        if child.etype in _BLOCK_ENTITY_TYPES:
            prev_text = "".join(parts)
            if prev_text and not prev_text.endswith("\n"):
                parts.append("\n")
            parts.append(rendered_child)
            if child.end < node.end and text[child.end : child.end + 1] != "\n":
                parts.append("\n")
        else:
            parts.append(rendered_child)
        cursor = child.end
    if cursor < node.end:
        parts.append(text[cursor : node.end])
    rendered = "".join(parts)

    etype = node.etype
    if etype == "root":
        return rendered
    if etype in ("blockquote", "expandable_blockquote"):
        lines = rendered.splitlines() or [""]
        return "\n".join(f"> {line}" if line else ">" for line in lines)

    lead, core, trail = _split_outer_ws(rendered)
    if not core:
        return rendered
    if etype == "text_link":
        url = str(_entity_attr(node.entity, "url", None) or "").strip()
        if url and url != core:
            return f"{lead}[{core}]({url}){trail}"
        return rendered
    if etype == "text_mention":
        user = _entity_attr(node.entity, "user", None)
        tags: list[str] = []
        uname = str(_entity_attr(user, "username", None) or "").strip().lstrip("@")
        if uname:
            tags.append(f"@{uname}")
        uid = _entity_attr(user, "id", None)
        if isinstance(uid, int) and not isinstance(uid, bool):
            tags.append(f"user_id={uid}")
        if tags:
            return f"{lead}{core} ({', '.join(tags)}){trail}"
        return rendered
    if etype == "date_time":
        dt_str = _format_local_datetime(_entity_attr(node.entity, "unix_time", None))
        if dt_str and dt_str not in core:
            return f"{lead}{core} ({dt_str}){trail}"
        return rendered
    if etype == "spoiler":
        return f"{lead}||{core}||{trail}"
    if etype == "strikethrough":
        return f"{lead}~~{core}~~{trail}"
    if etype == "bold":
        return f"{lead}**{core}**{trail}"
    if etype == "italic":
        return f"{lead}*{core}*{trail}"
    return rendered


def render_message_entities(text: str, entities: Any) -> str:
    """Render Telegram UTF-16 message entities (text_link, pre, spoiler, quotes, etc.) into text."""
    if not text or not entities:
        return text
    u16_map = _utf16_offset_map(text)
    u16_len = len(u16_map) - 1

    # (start, -end, priority, seq, end, etype, entity)
    pending: list[tuple[int, int, int, int, int, str, Any]] = []
    seen_exact: set[tuple[int, int, str]] = set()
    for seq, ent in enumerate(entities):
        raw_type = str(_entity_attr(ent, "type", "") or "").strip().lower()
        prio = _ENTITY_PRIORITY.get(raw_type)
        if prio is None:
            continue
        off = _entity_attr(ent, "offset", None)
        length = _entity_attr(ent, "length", None)
        if (
            not isinstance(off, int)
            or isinstance(off, bool)
            or not isinstance(length, int)
            or isinstance(length, bool)
            or length <= 0
        ):
            continue
        u_start = max(0, min(off, u16_len))
        u_end = max(u_start, min(off + length, u16_len))
        py_start = u16_map[u_start]
        py_end = u16_map[u_end]
        if py_end <= py_start:
            continue
        exact_key = (py_start, py_end, raw_type)
        if exact_key in seen_exact:
            continue
        seen_exact.add(exact_key)
        pending.append((py_start, -py_end, prio, seq, py_end, raw_type, ent))

    if not pending:
        return text

    pending.sort()
    root = _EntityNode(start=0, end=len(text), etype="root", entity=None)
    stack: list[_EntityNode] = [root]

    while pending:
        py_start, _neg_end, prio, seq, py_end, raw_type, ent = pending.pop(0)
        while len(stack) > 1 and py_start >= stack[-1].end:
            stack.pop()
        parent = stack[-1]
        if parent.etype in _VERBATIM_ENTITY_TYPES:
            continue
        actual_end = py_end
        if py_end > parent.end:
            # Split crossing entities so tags stay balanced without losing trailing span content.
            actual_end = parent.end
            if py_end > parent.end and raw_type not in _VERBATIM_ENTITY_TYPES:
                rem_key = (parent.end, py_end, raw_type)
                if rem_key not in seen_exact:
                    seen_exact.add(rem_key)
                    pending.append((parent.end, -py_end, prio, seq, py_end, raw_type, ent))
                    pending.sort()
        if actual_end <= py_start:
            continue
        if parent.children and py_start < parent.children[-1].end:
            continue
        node = _EntityNode(start=py_start, end=actual_end, etype=raw_type, entity=ent)
        parent.children.append(node)
        stack.append(node)

    return _render_entity_node(text, root)


def extract_message_text(msg: Any) -> str:
    """Extract trimmed text or caption from a Telegram message with entities rendered."""
    if msg is None:
        return ""
    raw_text = getattr(msg, "text", None)
    if isinstance(raw_text, str) and raw_text.strip():
        return render_message_entities(raw_text, getattr(msg, "entities", None)).strip()
    raw_caption = getattr(msg, "caption", None)
    if isinstance(raw_caption, str) and raw_caption.strip():
        return render_message_entities(
            raw_caption, getattr(msg, "caption_entities", None)
        ).strip()
    return ""


def extract_quote_text(msg: Any) -> str:
    """Extract trimmed quoted excerpt text from a Telegram message, preserving entities."""
    quote = getattr(msg, "quote", None)
    if quote is None:
        return ""
    raw = getattr(quote, "text", None)
    if not isinstance(raw, str) or not raw.strip():
        return ""
    return render_message_entities(raw, getattr(quote, "entities", None)).strip()


def _extract_timestamp(dt: Any) -> float | None:
    """Convert a datetime or numeric timestamp into epoch seconds, or None."""
    if dt is None or isinstance(dt, bool):
        return None
    if isinstance(dt, (int, float)):
        return float(dt)
    ts_fn = getattr(dt, "timestamp", None)
    if callable(ts_fn):
        try:
            val = ts_fn()
            if isinstance(val, (int, float)) and not isinstance(val, bool):
                return float(val)
        except Exception:
            return None
    return None


def extract_message_metadata(
    msg: Any, *, fallback_filename: str | None = None
) -> dict[str, Any]:
    """Extract normalized media kind, filename, timestamps, and text from a Telegram message."""
    if msg is None:
        return {
            "kind": "text",
            "filename": fallback_filename,
            "media_group_id": None,
            "sent_at": None,
            "edited_at": None,
            "full_text": None,
        }

    kind = "text"
    filename: str | None = None
    for field_name in (
        "audio",
        "voice",
        "document",
        "photo",
        "video",
        "video_note",
        "animation",
        "sticker",
    ):
        media_obj = getattr(msg, field_name, None)
        present = bool(media_obj) if field_name == "photo" else (media_obj is not None)
        if not present:
            continue
        kind = field_name
        if field_name in ("audio", "document", "video", "animation"):
            raw_fn = getattr(media_obj, "file_name", None)
            if isinstance(raw_fn, str) and raw_fn.strip():
                filename = raw_fn.strip()
        break

    if kind == "text":
        # Check venue before location because Telegram attaches both on venue messages.
        for non_file_field in (
            "venue",
            "location",
            "contact",
            "poll",
            "checklist",
            "checklist_tasks_done",
            "checklist_tasks_added",
            "poll_option_added",
            "poll_option_deleted",
            "dice",
            "story",
            "game",
            "invoice",
            "paid_media",
            "pinned_message",
            "web_app_data",
        ):
            if getattr(msg, non_file_field, None) is not None:
                kind = non_file_field
                break

    if kind == "text":
        for service_field in (
            "forum_topic_created",
            "forum_topic_edited",
            "forum_topic_closed",
            "forum_topic_reopened",
            "general_forum_topic_hidden",
            "general_forum_topic_unhidden",
        ):
            if getattr(msg, service_field, None) is not None:
                kind = "service"
                break

    if filename is None and fallback_filename is not None:
        filename = fallback_filename

    raw_mgid = getattr(msg, "media_group_id", None)
    media_group_id = raw_mgid if isinstance(raw_mgid, str) and raw_mgid else None

    full_text = extract_message_text(msg) or None

    return {
        "kind": kind,
        "filename": filename,
        "media_group_id": media_group_id,
        "sent_at": _extract_timestamp(getattr(msg, "date", None)),
        "edited_at": _extract_timestamp(getattr(msg, "edit_date", None)),
        "full_text": full_text,
    }


def format_exception_text(exc: BaseException) -> str:
    """Return a non-empty human-readable description for an exception."""
    msg = str(exc).strip()
    if msg:
        return msg
    cause = exc.__cause__
    if cause is not None:
        cause_msg = str(cause).strip()
        if cause_msg:
            return f"{type(exc).__name__}: {cause_msg}"
    return type(exc).__name__

