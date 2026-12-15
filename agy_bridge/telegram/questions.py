"""Interactive inline-button question state, rendering, and answer formatting."""

from __future__ import annotations

import html
import time
from dataclasses import dataclass, field
from typing import Any

from telegram import InlineKeyboardButton, InlineKeyboardMarkup

from agy_bridge.telegram.helpers import markdown_to_telegram_html


@dataclass
class PendingQuestion:
    token: str
    thread_id: int
    message_id: int | None
    preamble: str
    questions: list[dict[str, Any]]
    selections: dict[int, list[int]] = field(default_factory=dict)
    created_at: float = field(default_factory=time.time)


def truncate_button(text: str, limit: int = 52) -> str:
    clean = " ".join(text.split())
    if len(clean) <= limit:
        return clean
    return clean[: limit - 1] + "…"


def format_question_html(
    pq: PendingQuestion, *, answered_summary: str | None = None
) -> str:
    parts: list[str] = []
    if pq.preamble.strip():
        parts.append(markdown_to_telegram_html(pq.preamble.strip()))
    multi_q = len(pq.questions) > 1
    q_blocks: list[str] = []
    for q_idx, q in enumerate(pq.questions):
        prefix = f"{q_idx + 1}. " if multi_q else ""
        lines = [f"❓ <b>{prefix}{html.escape(str(q['question']))}</b>"]
        for opt_idx, opt in enumerate(q["options"]):
            lines.append(f"{opt_idx + 1}. {html.escape(str(opt))}")
        q_blocks.append("\n".join(lines))
    parts.append("\n\n".join(q_blocks))
    if answered_summary is not None:
        parts.append(f"✅ <b>Selected:</b> {html.escape(answered_summary)}")
    else:
        if not multi_q and not pq.questions[0].get("is_multi_select"):
            hint = "Tap an option below, or reply with your own text."
        elif not multi_q:
            hint = "Toggle one or more options, then tap Submit — or reply with text."
        else:
            hint = "Select an option for each question, then tap Submit — or reply with text."
        parts.append(f"<i>{hint}</i>")
    return "\n\n".join(parts)


def question_markup(pq: PendingQuestion) -> InlineKeyboardMarkup:
    multi_q = len(pq.questions) > 1
    needs_submit = multi_q or bool(pq.questions[0].get("is_multi_select"))
    rows: list[list[InlineKeyboardButton]] = []
    for q_idx, q in enumerate(pq.questions):
        is_multi_opt = bool(q.get("is_multi_select"))
        chosen = set(pq.selections.get(q_idx, []))
        for opt_idx, opt in enumerate(q["options"]):
            if not multi_q and not is_multi_opt:
                btn_text = truncate_button(f"{opt_idx + 1}. {opt}")
            elif is_multi_opt:
                box = "✅" if opt_idx in chosen else "⬜"
                num = f"Q{q_idx + 1}.{opt_idx + 1}" if multi_q else f"{opt_idx + 1}."
                btn_text = truncate_button(f"{box} {num} {opt}")
            else:
                dot = "🔘" if opt_idx in chosen else "⚪"
                btn_text = truncate_button(f"{dot} Q{q_idx + 1}.{opt_idx + 1} {opt}")
            rows.append(
                [
                    InlineKeyboardButton(
                        btn_text,
                        callback_data=f"aq:{pq.token}:{q_idx}:{opt_idx}",
                    )
                ]
            )
    if needs_submit:
        rows.append(
            [InlineKeyboardButton("✅ Submit", callback_data=f"aq_sub:{pq.token}")]
        )
    return InlineKeyboardMarkup(rows)


def format_question_answer(pq: PendingQuestion) -> str:
    if len(pq.questions) == 1:
        q = pq.questions[0]
        opts = [str(q["options"][i]) for i in sorted(pq.selections.get(0, []))]
        return ", ".join(opts)
    lines: list[str] = []
    for q_idx, q in enumerate(pq.questions):
        opts = [str(q["options"][i]) for i in sorted(pq.selections.get(q_idx, []))]
        lines.append(f"{q['question']}: {', '.join(opts)}")
    return "\n".join(lines)


class QuestionStore:
    """In-memory store for active per-topic inline `ask_question` prompts."""

    def __init__(self, max_items: int = 100) -> None:
        self._max_items = max(1, max_items)
        self._by_token: dict[str, PendingQuestion] = {}
        self._topic_token: dict[int, str] = {}

    def has_for_topic(self, thread_id: int) -> bool:
        return thread_id in self._topic_token

    def get(self, token: str) -> PendingQuestion | None:
        return self._by_token.get(token)

    def register(self, pq: PendingQuestion) -> None:
        self._by_token[pq.token] = pq
        self._topic_token[pq.thread_id] = pq.token
        while len(self._by_token) > self._max_items:
            oldest_tok = next(iter(self._by_token))
            if oldest_tok == pq.token:
                break
            removed = self._by_token.pop(oldest_tok, None)
            if (
                removed is not None
                and self._topic_token.get(removed.thread_id) == oldest_tok
            ):
                self._topic_token.pop(removed.thread_id, None)

    def pop(self, token: str) -> PendingQuestion | None:
        pq = self._by_token.pop(token, None)
        if pq is not None and self._topic_token.get(pq.thread_id) == token:
            self._topic_token.pop(pq.thread_id, None)
        return pq

    def pop_for_topic(self, thread_id: int) -> PendingQuestion | None:
        tok = self._topic_token.pop(thread_id, None)
        if tok is None:
            return None
        return self._by_token.pop(tok, None)

    @staticmethod
    def toggle_option(pq: PendingQuestion, q_idx: int, opt_idx: int) -> None:
        q = pq.questions[q_idx]
        cur = list(pq.selections.get(q_idx, []))
        if q.get("is_multi_select"):
            if opt_idx in cur:
                cur.remove(opt_idx)
            else:
                cur.append(opt_idx)
            pq.selections[q_idx] = cur
        else:
            pq.selections[q_idx] = [opt_idx]
