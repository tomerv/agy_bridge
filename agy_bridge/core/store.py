"""SQLite-backed persistent state for topic sessions, models, offsets, and file tokens."""

from __future__ import annotations

import json
import math
import secrets
import sqlite3
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from agy_bridge.core.topic_state import DEFAULT_QUOTA_AUTO_RESUME
from agy_bridge.core.workspace import default_topic_label, resolve_topic_label

SENDER_USER = "user"
SENDER_BOT = "bot"
SENDER_BOT_BRIDGE = "bot (bridge)"
SENDER_BOT_IPC = "bot (ipc)"
SENDER_BOT_NOTIFY = "bot (notify)"
SENDER_USER_COMMAND = "user (bridge command)"

MAX_MESSAGES_PER_TOPIC = 5000
MAX_FULL_TEXT_CHARS = 4096
MAX_PENDING_REACTIONS_PER_TOPIC = 25
_SQL_IN_CHUNK_SIZE = 500
_META_WEEKLY_QUOTA_RESET = "weekly_quota_reset"


def _normalize_positive_ids(message_ids: Sequence[int]) -> list[int]:
    return sorted(
        {
            int(mid)
            for mid in message_ids
            if not isinstance(mid, bool) and int(mid) > 0
        }
    )

_MESSAGE_EXTRA_COLUMNS: tuple[tuple[str, str], ...] = (
    ("kind", "TEXT"),
    ("filename", "TEXT"),
    ("full_text", "TEXT"),
    ("media_group_id", "TEXT"),
    ("reply_to_message_id", "INTEGER"),
    ("sent_at", "REAL"),
    ("edited_at", "REAL"),
    ("deleted_at", "REAL"),
    ("copied_from_id", "INTEGER"),
    ("turn_cost_id", "INTEGER"),
)


class SessionStore:
    """Thread-safe SQLite store mapping Telegram topic IDs to agy workspaces."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._lock = threading.RLock()
        self._latest_msg_id: dict[int, int] = {}
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL;")
            self._conn.execute("PRAGMA synchronous=NORMAL;")
            self._init_schema()
            for r in self._conn.execute(
                "SELECT thread_id, MAX(message_id) AS max_id FROM messages GROUP BY thread_id"
            ).fetchall():
                if r["max_id"] is not None:
                    self._latest_msg_id[int(r["thread_id"])] = int(r["max_id"])

    def _ensure_columns(
        self, table: str, columns: Sequence[tuple[str, str]]
    ) -> None:
        existing = {
            str(r["name"])
            for r in self._conn.execute(f"PRAGMA table_info({table})").fetchall()
        }
        for col_name, col_type in columns:
            if col_name not in existing:
                self._conn.execute(
                    f"ALTER TABLE {table} ADD COLUMN {col_name} {col_type}"
                )

    def _init_schema(self) -> None:
        self._conn.executescript(
            f"""
            CREATE TABLE IF NOT EXISTS topics (
                thread_id INTEGER PRIMARY KEY,
                workspace_dir TEXT NOT NULL,
                conversation_id TEXT,
                label TEXT NOT NULL,
                model_spec TEXT,
                context_used INTEGER,
                context_size INTEGER,
                context_updated_at REAL,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS file_tokens (
                token TEXT PRIMARY KEY,
                thread_id INTEGER NOT NULL,
                rel_path TEXT NOT NULL,
                created_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS messages (
                message_id INTEGER PRIMARY KEY,
                thread_id INTEGER NOT NULL,
                sender TEXT NOT NULL,
                preview TEXT NOT NULL,
                created_at REAL NOT NULL,
                kind TEXT,
                filename TEXT,
                full_text TEXT,
                media_group_id TEXT,
                reply_to_message_id INTEGER,
                sent_at REAL,
                edited_at REAL,
                deleted_at REAL,
                copied_from_id INTEGER,
                turn_cost_id INTEGER
            );

            CREATE TABLE IF NOT EXISTS active_turns (
                thread_id INTEGER PRIMARY KEY,
                kind TEXT NOT NULL,
                prompt TEXT NOT NULL,
                steered INTEGER NOT NULL DEFAULT 0,
                dispatched INTEGER NOT NULL DEFAULT 0,
                status_msg_id INTEGER,
                outbox_snap_json TEXT,
                resume_count INTEGER NOT NULL DEFAULT 0,
                started_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS topic_queues (
                thread_id INTEGER PRIMARY KEY,
                items_json TEXT NOT NULL,
                updated_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS quota_holds (
                thread_id INTEGER PRIMARY KEY,
                kind TEXT NOT NULL,
                prompt TEXT NOT NULL,
                steered INTEGER NOT NULL DEFAULT 0,
                had_work INTEGER NOT NULL DEFAULT 0,
                outbox_snap_json TEXT,
                quota_group TEXT,
                reset_at REAL NOT NULL,
                auto_resume INTEGER NOT NULL DEFAULT {int(DEFAULT_QUOTA_AUTO_RESUME)},
                retry_count INTEGER NOT NULL DEFAULT 0,
                notice_msg_id INTEGER,
                reason_text TEXT NOT NULL,
                source_msgs_json TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );

            CREATE TABLE IF NOT EXISTS turn_costs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                thread_id INTEGER NOT NULL,
                conversation_id TEXT,
                kind TEXT NOT NULL,
                model TEXT,
                pricing_model TEXT,
                status TEXT NOT NULL,
                duration_s REAL,
                input_tokens INTEGER,
                cache_read_tokens INTEGER,
                output_tokens INTEGER,
                thinking_tokens INTEGER,
                total_tokens INTEGER,
                input_usd REAL,
                cache_read_usd REAL,
                output_usd REAL,
                thinking_usd REAL,
                total_usd REAL,
                min_usd REAL,
                max_usd REAL,
                estimated INTEGER NOT NULL DEFAULT 0,
                by_model_json TEXT,
                finished_at REAL NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_turn_costs_finished ON turn_costs (finished_at);
            CREATE INDEX IF NOT EXISTS idx_turn_costs_thread_finished ON turn_costs (thread_id, finished_at);
            CREATE INDEX IF NOT EXISTS idx_turn_costs_conv ON turn_costs (conversation_id);

            CREATE TABLE IF NOT EXISTS pending_reactions (
                thread_id INTEGER NOT NULL,
                message_id INTEGER NOT NULL,
                emoji TEXT NOT NULL,
                action TEXT NOT NULL,
                sender TEXT,
                preview TEXT,
                updated_at REAL NOT NULL,
                PRIMARY KEY (thread_id, message_id, emoji)
            );
            CREATE INDEX IF NOT EXISTS idx_pending_reactions_thread ON pending_reactions (thread_id, updated_at);
            """
        )
        self._ensure_columns(
            "topics",
            (
                ("model_spec", "TEXT"),
                ("context_used", "INTEGER"),
                ("context_size", "INTEGER"),
                ("context_updated_at", "REAL"),
            ),
        )
        self._ensure_columns("quota_holds", (("source_msgs_json", "TEXT"),))
        self._ensure_columns("messages", _MESSAGE_EXTRA_COLUMNS)
        self._conn.execute(
            "UPDATE messages SET sent_at = created_at WHERE sent_at IS NULL"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_messages_thread_msg ON messages (thread_id, message_id)"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_messages_turn_cost ON messages (turn_cost_id)"
        )
        self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    @staticmethod
    def _row_to_topic(row: sqlite3.Row | None) -> dict[str, Any] | None:
        if row is None:
            return None
        raw_model = row["model_spec"]
        model_spec: dict[str, Any] | None = None
        if raw_model:
            try:
                parsed = json.loads(str(raw_model))
                if isinstance(parsed, dict):
                    model_spec = parsed
            except json.JSONDecodeError:
                model_spec = None
        raw_ctx_used = row["context_used"]
        raw_ctx_size = row["context_size"]
        raw_ctx_updated = row["context_updated_at"]
        return {
            "thread_id": int(row["thread_id"]),
            "workspace_dir": str(row["workspace_dir"]),
            "conversation_id": row["conversation_id"],
            "label": str(row["label"]),
            "model_spec": model_spec,
            "context_used": int(raw_ctx_used) if raw_ctx_used is not None else None,
            "context_size": int(raw_ctx_size) if raw_ctx_size is not None else None,
            "context_updated_at": float(raw_ctx_updated) if raw_ctx_updated is not None else None,
            "created_at": float(row["created_at"]),
            "updated_at": float(row["updated_at"]),
        }

    def get_topic(self, thread_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM topics WHERE thread_id = ?", (int(thread_id),)
            ).fetchone()
            return self._row_to_topic(row)

    def upsert_topic(
        self,
        thread_id: int,
        workspace_dir: str | Path,
        label: str | None = None,
        *,
        overwrite_label: bool = True,
    ) -> dict[str, Any]:
        now = time.time()
        tid = int(thread_id)
        ws = str(workspace_dir)
        default_label = default_topic_label(tid)
        clean = label.strip() if isinstance(label, str) and label.strip() else ""
        with self._lock:
            existing = self.get_topic(tid)
            if existing is None:
                effective_label = clean or default_label
                self._conn.execute(
                    """
                    INSERT INTO topics (thread_id, workspace_dir, conversation_id, label, model_spec, created_at, updated_at)
                    VALUES (?, ?, NULL, ?, NULL, ?, ?)
                    """,
                    (tid, ws, effective_label, now, now),
                )
            else:
                existing_label = str(existing.get("label") or "").strip()
                can_replace = bool(
                    clean
                    and (
                        overwrite_label
                        or not existing_label
                        or existing_label == default_label
                    )
                )
                effective_label = clean if can_replace else existing["label"]
                self._conn.execute(
                    """
                    UPDATE topics
                    SET workspace_dir = ?, label = ?, updated_at = ?
                    WHERE thread_id = ?
                    """,
                    (ws, effective_label, now, tid),
                )
            self._conn.commit()
            return self.get_topic(tid)  # type: ignore[return-value]

    def get_topic_model(self, thread_id: int) -> dict[str, Any] | None:
        topic = self.get_topic(thread_id)
        if topic is None:
            return None
        return topic.get("model_spec")

    def set_topic_model(
        self, thread_id: int, model_spec: dict[str, Any] | None
    ) -> None:
        now = time.time()
        encoded = json.dumps(model_spec) if model_spec is not None else None
        with self._lock:
            self._conn.execute(
                "UPDATE topics SET model_spec = ?, updated_at = ? WHERE thread_id = ?",
                (encoded, now, int(thread_id)),
            )
            self._conn.commit()

    def set_topic_context(
        self,
        thread_id: int,
        *,
        used: int | None,
        size: int | None,
        updated_at: float | None = None,
        preserve_size: bool = True,
    ) -> None:
        clean_used: int | None = None
        if used is not None:
            if isinstance(used, bool) or not isinstance(used, int) or used < 0:
                raise ValueError(f"context_used must be a non-negative int, got {used!r}")
            clean_used = used
        clean_size: int | None = None
        if size is not None:
            if isinstance(size, bool) or not isinstance(size, int) or size < 0:
                raise ValueError(f"context_size must be a non-negative int, got {size!r}")
            clean_size = size if size > 0 else None
        now = time.time()
        ctx_ts = float(updated_at) if updated_at is not None else now
        with self._lock:
            if preserve_size:
                self._conn.execute(
                    """
                    UPDATE topics
                    SET context_used = ?,
                        context_size = COALESCE(?, context_size),
                        context_updated_at = ?,
                        updated_at = ?
                    WHERE thread_id = ?
                    """,
                    (clean_used, clean_size, ctx_ts, now, int(thread_id)),
                )
            else:
                self._conn.execute(
                    """
                    UPDATE topics
                    SET context_used = ?,
                        context_size = ?,
                        context_updated_at = ?,
                        updated_at = ?
                    WHERE thread_id = ?
                    """,
                    (clean_used, clean_size, ctx_ts, now, int(thread_id)),
                )
            self._conn.commit()

    def set_conversation_id(self, thread_id: int, conversation_id: str) -> None:
        now = time.time()
        tid = int(thread_id)
        with self._lock:
            row = self._conn.execute(
                "SELECT conversation_id FROM topics WHERE thread_id = ?", (tid,)
            ).fetchone()
            existing = str(row["conversation_id"]) if row is not None and row["conversation_id"] is not None else None
            if existing != conversation_id:
                self._conn.execute(
                    """
                    UPDATE topics
                    SET conversation_id = ?,
                        context_used = NULL,
                        context_size = NULL,
                        context_updated_at = NULL,
                        updated_at = ?
                    WHERE thread_id = ?
                    """,
                    (conversation_id, now, tid),
                )
            else:
                self._conn.execute(
                    "UPDATE topics SET conversation_id = ?, updated_at = ? WHERE thread_id = ?",
                    (conversation_id, now, tid),
                )
            self._conn.commit()

    def clear_conversation_id(self, thread_id: int) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                UPDATE topics
                SET conversation_id = NULL,
                    context_used = NULL,
                    context_size = NULL,
                    context_updated_at = NULL,
                    updated_at = ?
                WHERE thread_id = ?
                """,
                (now, int(thread_id)),
            )
            self._conn.commit()

    def update_label(self, thread_id: int, label: str) -> None:
        clean = label.strip()
        if not clean:
            return
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE topics SET label = ?, updated_at = ? WHERE thread_id = ?",
                (clean, now, int(thread_id)),
            )
            self._conn.commit()

    def list_topics(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM topics ORDER BY thread_id ASC"
            ).fetchall()
            return [self._row_to_topic(r) for r in rows if r is not None]

    def find_topics_by_label(self, name: str) -> list[dict[str, Any]]:
        needle = name.strip().lstrip("#").casefold()
        if not needle:
            return []
        return [
            topic
            for topic in self.list_topics()
            if topic["label"].strip().lstrip("#").casefold() == needle
        ]

    def find_topic_by_label(self, name: str) -> dict[str, Any] | None:
        matches = self.find_topics_by_label(name)
        return matches[0] if matches else None

    def list_topics_with_stats(self) -> list[dict[str, Any]]:
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT
                    t.*,
                    COUNT(m.message_id) AS message_count,
                    SUM(
                        CASE
                            WHEN m.message_id IS NOT NULL AND m.deleted_at IS NULL THEN 1
                            ELSE 0
                        END
                    ) AS live_message_count,
                    MIN(CASE WHEN m.deleted_at IS NULL THEN m.message_id END) AS oldest_msg_id,
                    MAX(CASE WHEN m.deleted_at IS NULL THEN m.message_id END) AS newest_msg_id
                FROM topics t
                LEFT JOIN messages m ON m.thread_id = t.thread_id
                GROUP BY t.thread_id
                ORDER BY t.thread_id ASC
                """
            ).fetchall()
        topics: list[dict[str, Any]] = []
        for row in rows:
            topic = self._row_to_topic(row)
            if topic is None:
                continue
            topic["message_count"] = int(row["message_count"] or 0)
            topic["live_message_count"] = int(row["live_message_count"] or 0)
            topic["oldest_msg_id"] = (
                int(row["oldest_msg_id"]) if row["oldest_msg_id"] is not None else None
            )
            topic["newest_msg_id"] = (
                int(row["newest_msg_id"]) if row["newest_msg_id"] is not None else None
            )
            topics.append(topic)
        return topics

    def get_meta(self, key: str, default: str | None = None) -> str | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT value FROM meta WHERE key = ?", (key,)
            ).fetchone()
            return str(row["value"]) if row is not None else default

    def set_meta(self, key: str, value: str) -> None:
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO meta (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (key, str(value)),
            )
            self._conn.commit()

    def delete_meta(self, key: str) -> None:
        with self._lock:
            self._conn.execute("DELETE FROM meta WHERE key = ?", (key,))
            self._conn.commit()

    def get_weekly_quota_reset(self) -> dict[str, Any] | None:
        """Return cached weekly quota reset metadata, or None if missing/invalid."""
        raw = self.get_meta(_META_WEEKLY_QUOTA_RESET)
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except (ValueError, TypeError):
            return None
        if not isinstance(data, dict):
            return None
        group = data.get("group")
        reset_iso = data.get("reset_iso")
        reset_ts = data.get("reset_ts")
        if not isinstance(group, str) or not group.strip():
            return None
        if not isinstance(reset_iso, str) or not reset_iso.strip():
            return None
        if (
            isinstance(reset_ts, bool)
            or not isinstance(reset_ts, (int, float))
            or not math.isfinite(float(reset_ts))
            or float(reset_ts) <= 0.0
        ):
            return None
        observed_at = data.get("observed_at")
        obs_val = (
            float(observed_at)
            if (
                not isinstance(observed_at, bool)
                and isinstance(observed_at, (int, float))
                and math.isfinite(float(observed_at))
            )
            else None
        )
        return {
            "group": group.strip(),
            "reset_ts": float(reset_ts),
            "reset_iso": reset_iso.strip(),
            "observed_at": obs_val,
        }

    def set_weekly_quota_reset(
        self,
        *,
        group: str,
        reset_ts: float,
        reset_iso: str,
        observed_at: float | None = None,
    ) -> None:
        """Persist observed weekly quota reset metadata in SQLite `meta`."""
        payload = {
            "group": str(group).strip(),
            "reset_ts": float(reset_ts),
            "reset_iso": str(reset_iso).strip(),
            "observed_at": float(time.time() if observed_at is None else observed_at),
        }
        self.set_meta(_META_WEEKLY_QUOTA_RESET, json.dumps(payload))

    def register_file_token(self, thread_id: int, rel_path: str) -> str:
        token = secrets.token_hex(4)
        now = time.time()
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO file_tokens (token, thread_id, rel_path, created_at)
                VALUES (?, ?, ?, ?)
                """,
                (token, int(thread_id), rel_path, now),
            )
            self._conn.execute(
                """
                DELETE FROM file_tokens
                WHERE token NOT IN (
                    SELECT token FROM file_tokens ORDER BY created_at DESC LIMIT 200
                )
                """
            )
            self._conn.commit()
        return token

    def resolve_file_token(self, token: str) -> tuple[int, str] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT thread_id, rel_path FROM file_tokens WHERE token = ?",
                (token,),
            ).fetchone()
            if row is None:
                return None
            return int(row["thread_id"]), str(row["rel_path"])

    def note_message_id(self, thread_id: int, message_id: int) -> None:
        tid = int(thread_id)
        mid = int(message_id)
        with self._lock:
            if mid > self._latest_msg_id.get(tid, 0):
                self._latest_msg_id[tid] = mid

    def is_latest_message(self, thread_id: int, message_id: int) -> bool:
        tid = int(thread_id)
        mid = int(message_id)
        with self._lock:
            latest = self._latest_msg_id.get(tid)
            return latest is None or mid >= latest

    @staticmethod
    def _row_to_message(row: sqlite3.Row) -> dict[str, Any]:
        created_at = float(row["created_at"])
        sent_at = float(row["sent_at"]) if row["sent_at"] is not None else created_at
        return {
            "message_id": int(row["message_id"]),
            "thread_id": int(row["thread_id"]),
            "sender": str(row["sender"]),
            "preview": str(row["preview"]),
            "created_at": created_at,
            "kind": str(row["kind"]) if row["kind"] is not None else None,
            "filename": str(row["filename"]) if row["filename"] is not None else None,
            "full_text": str(row["full_text"]) if row["full_text"] is not None else None,
            "media_group_id": (
                str(row["media_group_id"]) if row["media_group_id"] is not None else None
            ),
            "reply_to_message_id": (
                int(row["reply_to_message_id"])
                if row["reply_to_message_id"] is not None
                else None
            ),
            "sent_at": sent_at,
            "edited_at": float(row["edited_at"]) if row["edited_at"] is not None else None,
            "deleted_at": (
                float(row["deleted_at"]) if row["deleted_at"] is not None else None
            ),
            "copied_from_id": (
                int(row["copied_from_id"]) if row["copied_from_id"] is not None else None
            ),
            "turn_cost_id": (
                int(row["turn_cost_id"]) if row["turn_cost_id"] is not None else None
            ),
        }

    def record_message(
        self,
        message_id: int,
        thread_id: int,
        sender: str,
        preview: str,
        *,
        kind: str | None = None,
        filename: str | None = None,
        full_text: str | None = None,
        media_group_id: str | None = None,
        reply_to_message_id: int | None = None,
        sent_at: float | None = None,
        edited: bool = False,
        edited_at: float | None = None,
        copied_from_id: int | None = None,
        turn_cost_id: int | None = None,
        max_per_topic: int = MAX_MESSAGES_PER_TOPIC,
    ) -> None:
        clean = " ".join(preview.split())[:200]
        clean_full = full_text[:MAX_FULL_TEXT_CHARS] if full_text is not None else None
        now = time.time()
        eff_sent_at = float(sent_at) if sent_at is not None else now
        eff_edited_at = (
            float(edited_at) if edited_at is not None else (now if edited else None)
        )
        tid = int(thread_id)
        mid = int(message_id)
        keep_limit = max(1, int(max_per_topic))
        with self._lock:
            if mid > self._latest_msg_id.get(tid, 0):
                self._latest_msg_id[tid] = mid
            self._conn.execute(
                """
                INSERT INTO messages (
                    message_id, thread_id, sender, preview, created_at,
                    kind, filename, full_text, media_group_id, reply_to_message_id,
                    sent_at, edited_at, deleted_at, copied_from_id, turn_cost_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?, ?)
                ON CONFLICT(message_id) DO UPDATE SET
                    thread_id = excluded.thread_id,
                    sender = excluded.sender,
                    preview = excluded.preview,
                    created_at = messages.created_at,
                    kind = COALESCE(excluded.kind, messages.kind),
                    filename = COALESCE(excluded.filename, messages.filename),
                    full_text = COALESCE(excluded.full_text, messages.full_text),
                    media_group_id = COALESCE(excluded.media_group_id, messages.media_group_id),
                    reply_to_message_id = COALESCE(excluded.reply_to_message_id, messages.reply_to_message_id),
                    sent_at = COALESCE(messages.sent_at, excluded.sent_at),
                    edited_at = COALESCE(excluded.edited_at, messages.edited_at),
                    deleted_at = NULL,
                    copied_from_id = COALESCE(excluded.copied_from_id, messages.copied_from_id),
                    turn_cost_id = COALESCE(excluded.turn_cost_id, messages.turn_cost_id)
                """,
                (
                    mid,
                    tid,
                    sender,
                    clean,
                    now,
                    kind,
                    filename,
                    clean_full,
                    media_group_id,
                    reply_to_message_id,
                    eff_sent_at,
                    eff_edited_at,
                    copied_from_id,
                    int(turn_cost_id) if turn_cost_id is not None else None,
                ),
            )
            self._conn.execute(
                """
                DELETE FROM messages
                WHERE thread_id = ?
                  AND message_id NOT IN (
                      SELECT message_id FROM messages
                      WHERE thread_id = ?
                      ORDER BY message_id DESC
                      LIMIT ?
                  )
                """,
                (tid, tid, keep_limit),
            )
            self._conn.commit()

    def get_message_ref(self, message_id: int) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM messages WHERE message_id = ?",
                (int(message_id),),
            ).fetchone()
            if row is None:
                return None
            return self._row_to_message(row)

    def get_messages_by_ids(
        self, message_ids: Sequence[int]
    ) -> dict[int, dict[str, Any]]:
        ids = _normalize_positive_ids(message_ids)
        if not ids:
            return {}
        out: dict[int, dict[str, Any]] = {}
        with self._lock:
            for idx in range(0, len(ids), _SQL_IN_CHUNK_SIZE):
                chunk = ids[idx : idx + _SQL_IN_CHUNK_SIZE]
                placeholders = ",".join("?" for _ in chunk)
                rows = self._conn.execute(
                    f"SELECT * FROM messages WHERE message_id IN ({placeholders})",
                    chunk,
                ).fetchall()
                for row in rows:
                    msg = self._row_to_message(row)
                    out[msg["message_id"]] = msg
        return out

    def mark_messages_deleted(
        self, message_ids: Sequence[int], deleted_at: float | None = None
    ) -> int:
        ids = _normalize_positive_ids(message_ids)
        if not ids:
            return 0
        ts = float(deleted_at) if deleted_at is not None else time.time()
        updated = 0
        with self._lock:
            for idx in range(0, len(ids), _SQL_IN_CHUNK_SIZE):
                chunk = ids[idx : idx + _SQL_IN_CHUNK_SIZE]
                placeholders = ",".join("?" for _ in chunk)
                cur = self._conn.execute(
                    f"""
                    UPDATE messages
                    SET deleted_at = ?
                    WHERE message_id IN ({placeholders})
                      AND deleted_at IS NULL
                    """,
                    [ts, *chunk],
                )
                updated += int(cur.rowcount or 0)
            self._conn.commit()
        return updated

    def list_messages(
        self,
        *,
        thread_id: int | None = None,
        limit: int | None = 50,
        before_id: int | None = None,
        after_id: int | None = None,
        message_ids: Sequence[int] | None = None,
        sender: str | None = None,
        kind: str | None = None,
        search: str | None = None,
        include_deleted: bool = False,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []

        if thread_id is not None:
            clauses.append("thread_id = ?")
            params.append(int(thread_id))
        if not include_deleted:
            clauses.append("deleted_at IS NULL")
        if before_id is not None:
            clauses.append("message_id < ?")
            params.append(int(before_id))
        if after_id is not None:
            clauses.append("message_id > ?")
            params.append(int(after_id))
        if message_ids is not None:
            mids = _normalize_positive_ids(message_ids)
            if not mids:
                return []
            placeholders = ",".join("?" for _ in mids)
            clauses.append(f"message_id IN ({placeholders})")
            params.extend(mids)
        if sender is not None and sender.strip():
            s = sender.strip().casefold()
            if s in ("user", "bot"):
                clauses.append("(LOWER(sender) = ? OR LOWER(sender) LIKE ?)")
                params.extend([s, f"{s} (%"])
            else:
                clauses.append("LOWER(sender) = ?")
                params.append(s)
        if kind is not None and kind.strip():
            clauses.append("LOWER(COALESCE(kind, '')) = ?")
            params.append(kind.strip().casefold())

        eff_limit: int | None = int(limit) if limit is not None else None
        if eff_limit is not None and eff_limit <= 0:
            return []

        needle = search.strip().casefold() if isinstance(search, str) and search.strip() else ""
        forward = after_id is not None and before_id is None
        order_dir = "ASC" if forward else "DESC"

        sql = "SELECT * FROM messages"
        if clauses:
            sql += " WHERE " + " AND ".join(clauses)
        sql += f" ORDER BY message_id {order_dir}"
        if not needle and eff_limit is not None:
            sql += " LIMIT ?"
            params.append(eff_limit)

        with self._lock:
            rows = self._conn.execute(sql, params).fetchall()

        items = [self._row_to_message(row) for row in rows]
        if needle:
            items = [
                msg
                for msg in items
                if needle in (msg["preview"] or "").casefold()
                or needle in (msg["full_text"] or "").casefold()
                or needle in (msg["filename"] or "").casefold()
            ]
            if eff_limit is not None:
                items = items[:eff_limit]
        if not forward:
            items.reverse()
        return items

    @staticmethod
    def _encode_outbox_snap(
        outbox_snap: dict[Path, tuple[int, int]] | None,
    ) -> str | None:
        if outbox_snap is None:
            return None
        return json.dumps(
            {str(p): [int(m), int(s)] for p, (m, s) in outbox_snap.items()}
        )

    @staticmethod
    def _decode_outbox_snap(raw_snap: Any) -> dict[Path, tuple[int, int]] | None:
        if not raw_snap:
            return None
        try:
            parsed = json.loads(str(raw_snap))
        except (json.JSONDecodeError, TypeError, ValueError):
            return None
        if not isinstance(parsed, dict):
            return None
        snap: dict[Path, tuple[int, int]] = {}
        for k, v in parsed.items():
            if isinstance(v, (list, tuple)) and len(v) == 2:
                try:
                    snap[Path(k)] = (int(v[0]), int(v[1]))
                except (TypeError, ValueError):
                    continue
        return snap

    def upsert_active_turn(
        self,
        thread_id: int,
        *,
        kind: str,
        prompt: str,
        steered: bool = False,
        dispatched: bool = False,
        status_msg_id: int | None = None,
        outbox_snap: dict[Path, tuple[int, int]] | None = None,
        resume_count: int = 0,
    ) -> None:
        """Persist or overwrite the in-flight turn record for crash/restart recovery."""
        now = time.time()
        tid = int(thread_id)
        snap_json = self._encode_outbox_snap(outbox_snap)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO active_turns (
                    thread_id, kind, prompt, steered, dispatched,
                    status_msg_id, outbox_snap_json, resume_count,
                    started_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(thread_id) DO UPDATE SET
                    kind = excluded.kind,
                    prompt = excluded.prompt,
                    steered = excluded.steered,
                    dispatched = excluded.dispatched,
                    status_msg_id = excluded.status_msg_id,
                    outbox_snap_json = excluded.outbox_snap_json,
                    resume_count = excluded.resume_count,
                    started_at = excluded.started_at,
                    updated_at = excluded.updated_at
                """,
                (
                    tid,
                    kind,
                    prompt,
                    int(bool(steered)),
                    int(bool(dispatched)),
                    status_msg_id,
                    snap_json,
                    int(resume_count),
                    now,
                    now,
                ),
            )
            self._conn.commit()

    def mark_active_turn_dispatched(self, thread_id: int) -> None:
        """Record that the active turn's prompt was dispatched to an agy session."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE active_turns SET dispatched = 1, updated_at = ? WHERE thread_id = ?",
                (now, int(thread_id)),
            )
            self._conn.commit()

    def set_active_turn_status_msg_id(
        self, thread_id: int, message_id: int | None
    ) -> None:
        """Track the active Telegram status message ID for cleanup on resume."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE active_turns SET status_msg_id = ?, updated_at = ? WHERE thread_id = ?",
                (message_id, now, int(thread_id)),
            )
            self._conn.commit()

    def bump_active_turn_resume(self, thread_id: int, resume_count: int) -> None:
        """Increment auto-resume counter and clear stale status_msg_id before re-queuing."""
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE active_turns SET resume_count = ?, status_msg_id = NULL, updated_at = ? WHERE thread_id = ?",
                (int(resume_count), now, int(thread_id)),
            )
            self._conn.commit()

    def clear_active_turn(self, thread_id: int) -> None:
        """Remove a topic's in-flight turn record once completed or cancelled."""
        with self._lock:
            self._conn.execute(
                "DELETE FROM active_turns WHERE thread_id = ?", (int(thread_id),)
            )
            self._conn.commit()

    def list_active_turns(self) -> list[dict[str, Any]]:
        """Return all persisted active turns ordered by start time."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM active_turns ORDER BY started_at ASC, thread_id ASC"
            ).fetchall()
            result: list[dict[str, Any]] = []
            for r in rows:
                msg_id = r["status_msg_id"]
                result.append(
                    {
                        "thread_id": int(r["thread_id"]),
                        "kind": str(r["kind"]),
                        "prompt": str(r["prompt"]),
                        "steered": bool(r["steered"]),
                        "dispatched": bool(r["dispatched"]),
                        "status_msg_id": int(msg_id) if msg_id is not None else None,
                        "outbox_snap": self._decode_outbox_snap(r["outbox_snap_json"]),
                        "resume_count": int(r["resume_count"]),
                        "started_at": float(r["started_at"]),
                        "updated_at": float(r["updated_at"]),
                    }
                )
            return result

    def set_topic_queue(self, thread_id: int, items: list[dict[str, Any]]) -> None:
        """Persist or delete a topic's queued follow-up items."""
        tid = int(thread_id)
        now = time.time()
        with self._lock:
            if not items:
                self._conn.execute(
                    "DELETE FROM topic_queues WHERE thread_id = ?", (tid,)
                )
            else:
                self._conn.execute(
                    """
                    INSERT INTO topic_queues (thread_id, items_json, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(thread_id) DO UPDATE SET
                        items_json = excluded.items_json,
                        updated_at = excluded.updated_at
                    """,
                    (tid, json.dumps(items), now),
                )
            self._conn.commit()

    def list_topic_queues(self) -> dict[int, list[dict[str, Any]]]:
        """Return persisted follow-up queues keyed by thread_id."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT thread_id, items_json FROM topic_queues ORDER BY thread_id ASC"
            ).fetchall()
            queues: dict[int, list[dict[str, Any]]] = {}
            for r in rows:
                try:
                    parsed = json.loads(str(r["items_json"]))
                except (json.JSONDecodeError, TypeError, ValueError):
                    continue
                if isinstance(parsed, list):
                    valid = [item for item in parsed if isinstance(item, dict)]
                    if valid:
                        queues[int(r["thread_id"])] = valid
            return queues

    @staticmethod
    def _encode_source_meta(
        source_msgs: list[dict[str, Any]] | None,
        text_prefix: str | None = None,
    ) -> str | None:
        if not source_msgs and text_prefix is None:
            return None
        return json.dumps(
            {
                "msgs": list(source_msgs or ()),
                "text_prefix": text_prefix,
            }
        )

    @staticmethod
    def _decode_source_meta(raw: Any) -> tuple[list[dict[str, Any]], str | None]:
        if not raw:
            return [], None
        try:
            parsed = json.loads(str(raw))
        except (json.JSONDecodeError, TypeError, ValueError):
            return [], None
        if isinstance(parsed, dict):
            raw_msgs = parsed.get("msgs")
            msgs = (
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
            prefix = parsed.get("text_prefix")
            return msgs, (str(prefix) if isinstance(prefix, str) else None)
        if isinstance(parsed, list):
            msgs = [
                dict(m)
                for m in parsed
                if isinstance(m, dict)
                and isinstance(m.get("msg_id"), int)
                and not isinstance(m.get("msg_id"), bool)
            ]
            return msgs, None
        return [], None

    def _row_to_quota_hold(self, row: sqlite3.Row) -> dict[str, Any]:
        msg_id = row["notice_msg_id"]
        source_msgs, text_prefix = self._decode_source_meta(row["source_msgs_json"])
        return {
            "thread_id": int(row["thread_id"]),
            "kind": str(row["kind"]),
            "prompt": str(row["prompt"]),
            "steered": bool(row["steered"]),
            "had_work": bool(row["had_work"]),
            "outbox_snap": self._decode_outbox_snap(row["outbox_snap_json"]),
            "quota_group": str(row["quota_group"]) if row["quota_group"] is not None else None,
            "reset_at": float(row["reset_at"]),
            "auto_resume": bool(row["auto_resume"]),
            "retry_count": int(row["retry_count"]),
            "notice_msg_id": int(msg_id) if msg_id is not None else None,
            "reason_text": str(row["reason_text"]),
            "source_msgs": source_msgs,
            "text_prefix": text_prefix,
            "created_at": float(row["created_at"]),
            "updated_at": float(row["updated_at"]),
        }

    def upsert_quota_hold(
        self,
        thread_id: int,
        *,
        kind: str,
        prompt: str,
        steered: bool = False,
        had_work: bool = False,
        outbox_snap: dict[Path, tuple[int, int]] | None = None,
        quota_group: str | None = None,
        reset_at: float,
        auto_resume: bool = DEFAULT_QUOTA_AUTO_RESUME,
        retry_count: int = 0,
        notice_msg_id: int | None = None,
        reason_text: str = "",
        source_msgs: list[dict[str, Any]] | None = None,
        text_prefix: str | None = None,
    ) -> None:
        """Persist or replace a quota-exceeded hold record for a topic."""
        now = time.time()
        tid = int(thread_id)
        snap_json = self._encode_outbox_snap(outbox_snap)
        source_json = self._encode_source_meta(source_msgs, text_prefix)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO quota_holds (
                    thread_id, kind, prompt, steered, had_work,
                    outbox_snap_json, quota_group, reset_at, auto_resume,
                    retry_count, notice_msg_id, reason_text, source_msgs_json,
                    created_at, updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(thread_id) DO UPDATE SET
                    kind = excluded.kind,
                    prompt = excluded.prompt,
                    steered = excluded.steered,
                    had_work = excluded.had_work,
                    outbox_snap_json = excluded.outbox_snap_json,
                    quota_group = excluded.quota_group,
                    reset_at = excluded.reset_at,
                    auto_resume = excluded.auto_resume,
                    retry_count = excluded.retry_count,
                    notice_msg_id = excluded.notice_msg_id,
                    reason_text = excluded.reason_text,
                    source_msgs_json = excluded.source_msgs_json,
                    created_at = excluded.created_at,
                    updated_at = excluded.updated_at
                """,
                (
                    tid,
                    kind,
                    prompt,
                    int(bool(steered)),
                    int(bool(had_work)),
                    snap_json,
                    quota_group,
                    float(reset_at),
                    int(bool(auto_resume)),
                    int(retry_count),
                    notice_msg_id,
                    reason_text,
                    source_json,
                    now,
                    now,
                ),
            )
            self._conn.commit()

    def update_quota_hold_prompt(
        self,
        thread_id: int,
        *,
        prompt: str,
        source_msgs: list[dict[str, Any]] | None = None,
        text_prefix: str | None = None,
    ) -> None:
        """Update a held prompt and its originating message metadata in place."""
        now = time.time()
        tid = int(thread_id)
        source_json = self._encode_source_meta(source_msgs, text_prefix)
        with self._lock:
            self._conn.execute(
                "UPDATE quota_holds SET prompt = ?, source_msgs_json = ?, updated_at = ? WHERE thread_id = ?",
                (prompt, source_json, now, tid),
            )
            self._conn.commit()

    def get_quota_hold(self, thread_id: int) -> dict[str, Any] | None:
        """Return a topic's active quota hold record, if any."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM quota_holds WHERE thread_id = ?", (int(thread_id),)
            ).fetchone()
            return self._row_to_quota_hold(row) if row is not None else None

    def set_quota_hold_auto_resume(
        self,
        thread_id: int,
        auto_resume: bool,
        *,
        notice_msg_id: int | None = None,
    ) -> None:
        """Toggle auto-resume (and optionally update notice_msg_id) on a quota hold."""
        now = time.time()
        tid = int(thread_id)
        with self._lock:
            if notice_msg_id is not None:
                self._conn.execute(
                    "UPDATE quota_holds SET auto_resume = ?, notice_msg_id = ?, updated_at = ? WHERE thread_id = ?",
                    (int(bool(auto_resume)), int(notice_msg_id), now, tid),
                )
            else:
                self._conn.execute(
                    "UPDATE quota_holds SET auto_resume = ?, updated_at = ? WHERE thread_id = ?",
                    (int(bool(auto_resume)), now, tid),
                )
            self._conn.commit()

    def clear_quota_hold(self, thread_id: int) -> None:
        """Remove a topic's quota hold record."""
        with self._lock:
            self._conn.execute(
                "DELETE FROM quota_holds WHERE thread_id = ?", (int(thread_id),)
            )
            self._conn.commit()

    def list_quota_holds(self) -> list[dict[str, Any]]:
        """Return all active quota hold records ordered by reset_at."""
        with self._lock:
            rows = self._conn.execute(
                "SELECT * FROM quota_holds ORDER BY reset_at ASC, thread_id ASC"
            ).fetchall()
            return [self._row_to_quota_hold(r) for r in rows]

    @staticmethod
    def _parse_by_model_json(raw: Any) -> list[dict[str, Any]] | None:
        if not raw:
            return None
        try:
            parsed = json.loads(str(raw))
        except (TypeError, ValueError):
            return None
        if isinstance(parsed, list) and all(isinstance(item, dict) for item in parsed):
            return parsed or None
        return None

    @staticmethod
    def _opt_int(val: Any) -> int | None:
        if isinstance(val, bool) or val is None:
            return None
        try:
            return int(val)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _opt_float(val: Any) -> float | None:
        if isinstance(val, bool) or val is None:
            return None
        try:
            return float(val)
        except (TypeError, ValueError):
            return None

    def record_turn_cost(
        self,
        *,
        thread_id: int,
        conversation_id: str | None,
        kind: str,
        model: str | None,
        status: str,
        duration_s: float | None,
        total_tokens: int | None,
        token_usage: dict[str, Any] | None,
        cost_usd: dict[str, Any] | None,
        finished_at: float | None = None,
    ) -> int | None:
        """Persist one completed turn's token and USD cost record, returning row ID."""
        tok_dict = token_usage if isinstance(token_usage, dict) else {}
        cost_dict = cost_usd if isinstance(cost_usd, dict) else {}
        if total_tokens is None and not tok_dict and not cost_dict:
            return None

        in_tok = self._opt_int(tok_dict.get("input"))
        cache_tok = self._opt_int(tok_dict.get("cache_read"))
        out_tok = self._opt_int(tok_dict.get("output"))
        think_tok = self._opt_int(tok_dict.get("thinking"))
        tot_tok = self._opt_int(tok_dict.get("total"))
        if tot_tok is None:
            tot_tok = self._opt_int(total_tokens)

        pricing_model = (
            str(cost_dict["pricing_model"])
            if cost_dict.get("pricing_model") is not None
            else None
        )
        in_usd = self._opt_float(cost_dict.get("input_usd"))
        cache_usd = self._opt_float(cost_dict.get("cache_read_usd"))
        out_usd = self._opt_float(cost_dict.get("output_usd"))
        think_usd = self._opt_float(cost_dict.get("thinking_usd"))
        tot_usd = self._opt_float(cost_dict.get("total_usd"))
        estimated = bool(cost_dict.get("estimated", False))
        min_usd = self._opt_float(cost_dict.get("min_usd"))
        max_usd = self._opt_float(cost_dict.get("max_usd"))
        if tot_usd is not None:
            if min_usd is None:
                min_usd = tot_usd
            if max_usd is None:
                max_usd = tot_usd
        by_model_raw = cost_dict.get("by_model")
        by_model_json = (
            json.dumps(by_model_raw, separators=(",", ":"))
            if isinstance(by_model_raw, list) and by_model_raw
            else None
        )
        ts = time.time() if finished_at is None else float(finished_at)
        dur = self._opt_float(duration_s)

        with self._lock:
            cur = self._conn.execute(
                """
                INSERT INTO turn_costs (
                    thread_id, conversation_id, kind, model, pricing_model, status,
                    duration_s, input_tokens, cache_read_tokens, output_tokens,
                    thinking_tokens, total_tokens, input_usd, cache_read_usd,
                    output_usd, thinking_usd, total_usd, min_usd, max_usd,
                    estimated, by_model_json, finished_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    int(thread_id),
                    conversation_id,
                    str(kind),
                    model,
                    pricing_model,
                    str(status),
                    dur,
                    in_tok,
                    cache_tok,
                    out_tok,
                    think_tok,
                    tot_tok,
                    in_usd,
                    cache_usd,
                    out_usd,
                    think_usd,
                    tot_usd,
                    min_usd,
                    max_usd,
                    int(estimated),
                    by_model_json,
                    ts,
                ),
            )
            self._conn.commit()
            return int(cur.lastrowid) if cur.lastrowid is not None else None

    def summarize_costs(
        self,
        *,
        since_ts: float | None = None,
        thread_id: int | None = None,
        conversation_id: str | None = None,
    ) -> dict[str, Any]:
        """Aggregate token and USD costs across matching `turn_costs` rows."""
        clauses: list[str] = []
        params: list[Any] = []
        if since_ts is not None:
            clauses.append("tc.finished_at >= ?")
            params.append(float(since_ts))
        if thread_id is not None:
            clauses.append("tc.thread_id = ?")
            params.append(int(thread_id))
        if conversation_id is not None:
            clauses.append("tc.conversation_id = ?")
            params.append(str(conversation_id))
        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""

        sql = f"""
            SELECT tc.*, t.label AS topic_label
            FROM turn_costs tc
            LEFT JOIN topics t ON t.thread_id = tc.thread_id
            {where_sql}
            ORDER BY tc.finished_at DESC, tc.id DESC
        """
        with self._lock:
            rows = self._conn.execute(sql, tuple(params)).fetchall()

        turns = 0
        total_tokens = 0
        input_tokens = 0
        cache_read_tokens = 0
        output_tokens = 0
        thinking_tokens = 0
        total_usd = 0.0
        input_usd = 0.0
        cache_read_usd = 0.0
        output_usd = 0.0
        thinking_usd = 0.0
        min_usd = 0.0
        max_usd = 0.0
        any_estimated = False

        by_topic_map: dict[int, dict[str, Any]] = {}
        by_model_map: dict[str, dict[str, Any]] = {}

        for row in rows:
            turns += 1
            r_tot_tok = int(row["total_tokens"] or 0)
            r_in_tok = int(row["input_tokens"] or 0)
            r_cache_tok = int(row["cache_read_tokens"] or 0)
            r_out_tok = int(row["output_tokens"] or 0)
            r_think_tok = int(row["thinking_tokens"] or 0)
            r_tot_usd = float(row["total_usd"] or 0.0)
            r_in_usd = float(row["input_usd"] or 0.0)
            r_cache_usd = float(row["cache_read_usd"] or 0.0)
            r_out_usd = float(row["output_usd"] or 0.0)
            r_think_usd = float(row["thinking_usd"] or 0.0)
            r_est = bool(row["estimated"])
            r_min_usd = float(row["min_usd"]) if r_est and row["min_usd"] is not None else r_tot_usd
            r_max_usd = float(row["max_usd"]) if r_est and row["max_usd"] is not None else r_tot_usd

            total_tokens += r_tot_tok
            input_tokens += r_in_tok
            cache_read_tokens += r_cache_tok
            output_tokens += r_out_tok
            thinking_tokens += r_think_tok
            total_usd += r_tot_usd
            input_usd += r_in_usd
            cache_read_usd += r_cache_usd
            output_usd += r_out_usd
            thinking_usd += r_think_usd
            min_usd += r_min_usd
            max_usd += r_max_usd
            if r_est:
                any_estimated = True

            tid = int(row["thread_id"])
            t_label = resolve_topic_label(tid, str(row["topic_label"] or ""))
            t_entry = by_topic_map.get(tid)
            if t_entry is None:
                t_entry = {
                    "thread_id": tid,
                    "label": t_label,
                    "turns": 0,
                    "total_tokens": 0,
                    "total_usd": 0.0,
                    "min_usd": 0.0,
                    "max_usd": 0.0,
                    "any_estimated": False,
                }
                by_topic_map[tid] = t_entry
            t_entry["turns"] += 1
            t_entry["total_tokens"] += r_tot_tok
            t_entry["total_usd"] += r_tot_usd
            t_entry["min_usd"] += r_min_usd
            t_entry["max_usd"] += r_max_usd
            if r_est:
                t_entry["any_estimated"] = True

            by_model_list = self._parse_by_model_json(row["by_model_json"])
            if by_model_list:
                for m in by_model_list:
                    m_key = str(m.get("model") or "unknown")
                    m_in = int(m.get("input") or 0)
                    m_cache = int(m.get("cache_read") or 0)
                    m_out = int(m.get("output") or 0)
                    m_tot = int(m.get("total") or (m_in + m_cache + m_out))
                    m_usd = float(m.get("total_usd") or 0.0)
                    m_entry = by_model_map.get(m_key)
                    if m_entry is None:
                        m_entry = {
                            "model": m_key,
                            "turns": 0,
                            "input_tokens": 0,
                            "cache_read_tokens": 0,
                            "output_tokens": 0,
                            "total_tokens": 0,
                            "total_usd": 0.0,
                            "min_usd": 0.0,
                            "max_usd": 0.0,
                            "any_estimated": False,
                        }
                        by_model_map[m_key] = m_entry
                    m_entry["turns"] += 1
                    m_entry["input_tokens"] += m_in
                    m_entry["cache_read_tokens"] += m_cache
                    m_entry["output_tokens"] += m_out
                    m_entry["total_tokens"] += m_tot
                    m_entry["total_usd"] += m_usd
                    m_entry["min_usd"] += m_usd
                    m_entry["max_usd"] += m_usd
            else:
                m_key = str(row["pricing_model"] or row["model"] or "unknown")
                m_entry = by_model_map.get(m_key)
                if m_entry is None:
                    m_entry = {
                        "model": m_key,
                        "turns": 0,
                        "input_tokens": 0,
                        "cache_read_tokens": 0,
                        "output_tokens": 0,
                        "total_tokens": 0,
                        "total_usd": 0.0,
                        "min_usd": 0.0,
                        "max_usd": 0.0,
                        "any_estimated": False,
                    }
                    by_model_map[m_key] = m_entry
                m_entry["turns"] += 1
                m_entry["input_tokens"] += r_in_tok
                m_entry["cache_read_tokens"] += r_cache_tok
                m_entry["output_tokens"] += r_out_tok
                m_entry["total_tokens"] += r_tot_tok
                m_entry["total_usd"] += r_tot_usd
                m_entry["min_usd"] += r_min_usd
                m_entry["max_usd"] += r_max_usd
                if r_est:
                    m_entry["any_estimated"] = True

        by_topic = sorted(
            (
                {
                    **entry,
                    "total_usd": round(entry["total_usd"], 6),
                    "min_usd": round(entry["min_usd"], 6),
                    "max_usd": round(entry["max_usd"], 6),
                }
                for entry in by_topic_map.values()
            ),
            key=lambda e: (-e["total_usd"], -e["turns"], e["thread_id"]),
        )
        by_model = sorted(
            (
                {
                    **entry,
                    "total_usd": round(entry["total_usd"], 6),
                    "min_usd": round(entry["min_usd"], 6),
                    "max_usd": round(entry["max_usd"], 6),
                }
                for entry in by_model_map.values()
            ),
            key=lambda e: (-e["total_usd"], -e["total_tokens"], e["model"]),
        )
        return {
            "turns": turns,
            "total_tokens": total_tokens,
            "input_tokens": input_tokens,
            "cache_read_tokens": cache_read_tokens,
            "output_tokens": output_tokens,
            "thinking_tokens": thinking_tokens,
            "total_usd": round(total_usd, 6),
            "input_usd": round(input_usd, 6),
            "cache_read_usd": round(cache_read_usd, 6),
            "output_usd": round(output_usd, 6),
            "thinking_usd": round(thinking_usd, 6),
            "min_usd": round(min_usd, 6),
            "max_usd": round(max_usd, 6),
            "any_estimated": any_estimated,
            "by_topic": by_topic,
            "by_model": by_model,
        }

    def _row_to_turn_cost(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "id": int(row["id"]),
            "thread_id": int(row["thread_id"]),
            "conversation_id": row["conversation_id"],
            "kind": str(row["kind"]),
            "model": row["model"],
            "pricing_model": row["pricing_model"],
            "status": str(row["status"]),
            "duration_s": float(row["duration_s"]) if row["duration_s"] is not None else None,
            "input_tokens": row["input_tokens"],
            "cache_read_tokens": row["cache_read_tokens"],
            "output_tokens": row["output_tokens"],
            "thinking_tokens": row["thinking_tokens"],
            "total_tokens": row["total_tokens"],
            "input_usd": row["input_usd"],
            "cache_read_usd": row["cache_read_usd"],
            "output_usd": row["output_usd"],
            "thinking_usd": row["thinking_usd"],
            "total_usd": row["total_usd"],
            "min_usd": row["min_usd"],
            "max_usd": row["max_usd"],
            "estimated": bool(row["estimated"]),
            "by_model": self._parse_by_model_json(row["by_model_json"]),
            "finished_at": float(row["finished_at"]),
        }

    def get_latest_turn_cost(self, thread_id: int | None = None) -> dict[str, Any] | None:
        """Return the most recent `turn_costs` record (optionally filtered by topic)."""
        with self._lock:
            if thread_id is not None:
                row = self._conn.execute(
                    "SELECT * FROM turn_costs WHERE thread_id = ? ORDER BY finished_at DESC, id DESC LIMIT 1",
                    (int(thread_id),),
                ).fetchone()
            else:
                row = self._conn.execute(
                    "SELECT * FROM turn_costs ORDER BY finished_at DESC, id DESC LIMIT 1"
                ).fetchone()
        if row is None:
            return None
        return self._row_to_turn_cost(row)

    def get_turn_cost_by_id(self, turn_cost_id: int) -> dict[str, Any] | None:
        """Return a specific `turn_costs` record by primary key ID."""
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM turn_costs WHERE id = ?",
                (int(turn_cost_id),),
            ).fetchone()
        if row is None:
            return None
        return self._row_to_turn_cost(row)

    def link_messages_to_turn_cost(
        self, turn_cost_id: int, message_ids: Sequence[int]
    ) -> int:
        """Associate one or more recorded message IDs with a `turn_costs` row."""
        ids = _normalize_positive_ids(message_ids)
        if not ids:
            return 0
        tc_id = int(turn_cost_id)
        updated = 0
        with self._lock:
            for idx in range(0, len(ids), _SQL_IN_CHUNK_SIZE):
                chunk = ids[idx : idx + _SQL_IN_CHUNK_SIZE]
                placeholders = ",".join("?" for _ in chunk)
                cur = self._conn.execute(
                    f"UPDATE messages SET turn_cost_id = ? WHERE message_id IN ({placeholders})",
                    [tc_id, *chunk],
                )
                updated += int(cur.rowcount or 0)
            self._conn.commit()
        return updated

    def resolve_turn_cost_for_message(
        self,
        thread_id: int,
        message_id: int,
        *,
        fallback_sent_at: float | None = None,
        fallback_sender: str | None = None,
        fallback_preview: str | None = None,
    ) -> dict[str, Any]:
        """Resolve a message to its `turn_costs` record via exact link or timestamp window."""
        msg_ref = self.get_message_ref(message_id)
        if msg_ref is not None and msg_ref.get("turn_cost_id") is not None:
            turn = self.get_turn_cost_by_id(int(msg_ref["turn_cost_id"]))
            if turn is not None:
                return {
                    "status": "exact",
                    "turn": turn,
                    "message": msg_ref,
                    "earliest_turn_at": None,
                }

        if msg_ref is not None:
            target_tid = int(msg_ref["thread_id"])
            sender = str(msg_ref["sender"])
            preview = str(msg_ref["preview"])
            msg_ts: float | None = float(msg_ref["created_at"])
            eff_msg = msg_ref
        else:
            target_tid = int(thread_id)
            sender = str(fallback_sender or "")
            preview = str(fallback_preview or "")
            msg_ts = float(fallback_sent_at) if fallback_sent_at is not None else None
            eff_msg = {
                "message_id": int(message_id),
                "thread_id": target_tid,
                "sender": sender,
                "preview": preview,
                "created_at": msg_ts,
                "sent_at": msg_ts,
            }

        with self._lock:
            earliest_row = self._conn.execute(
                "SELECT MIN(finished_at) AS min_fin FROM turn_costs"
            ).fetchone()
        earliest_turn_at = (
            float(earliest_row["min_fin"])
            if earliest_row is not None and earliest_row["min_fin"] is not None
            else None
        )

        if sender in (SENDER_BOT_BRIDGE, SENDER_BOT_NOTIFY):
            return {
                "status": "not_a_turn",
                "turn": None,
                "message": eff_msg,
                "earliest_turn_at": earliest_turn_at,
            }
        if sender == SENDER_USER_COMMAND:
            low_preview = preview.strip().lower()
            cmd_tok = low_preview.split(None, 1)[0] if low_preview else ""
            if cmd_tok == "/compact" or cmd_tok.startswith("/compact@"):
                want_kind: str | None = "compact"
            else:
                return {
                    "status": "not_a_turn",
                    "turn": None,
                    "message": eff_msg,
                    "earliest_turn_at": earliest_turn_at,
                }
        elif sender == SENDER_USER:
            want_kind = "prompt"
        elif sender in (SENDER_BOT, SENDER_BOT_IPC):
            want_kind = None
        else:
            return {
                "status": "not_a_turn",
                "turn": None,
                "message": eff_msg,
                "earliest_turn_at": earliest_turn_at,
            }

        if msg_ts is None:
            return {
                "status": "unmatched",
                "turn": None,
                "message": eff_msg,
                "earliest_turn_at": earliest_turn_at,
            }

        with self._lock:
            turn_rows = self._conn.execute(
                "SELECT * FROM turn_costs WHERE thread_id = ? ORDER BY finished_at ASC, id ASC",
                (target_tid,),
            ).fetchall()
        if not turn_rows:
            return {
                "status": "unmatched",
                "turn": None,
                "message": eff_msg,
                "earliest_turn_at": earliest_turn_at,
            }

        windows: list[tuple[float, float, dict[str, Any]]] = []
        for row in turn_rows:
            turn = self._row_to_turn_cost(row)
            fin = float(turn["finished_at"])
            dur = max(0.0, float(turn["duration_s"] or 0.0))
            windows.append((fin - dur, fin, turn))

        matched_turn: dict[str, Any] | None = None
        if sender == "bot":
            best_dist: float | None = None
            for idx, (s, f, turn) in enumerate(windows):
                next_s = windows[idx + 1][0] if idx + 1 < len(windows) else float("inf")
                upper = min(f + 60.0, next_s - 0.1)
                if s - 2.0 <= msg_ts <= upper:
                    dist = 0.0 if s <= msg_ts <= f else abs(msg_ts - f)
                    if best_dist is None or dist < best_dist:
                        best_dist = dist
                        matched_turn = turn
        elif sender == SENDER_BOT_IPC:
            for s, f, turn in windows:
                if s - 1.0 <= msg_ts <= f + 1.0:
                    matched_turn = turn
                    break
        else:
            for idx, (s, f, turn) in enumerate(windows):
                if turn["kind"] != want_kind:
                    continue
                if msg_ts > s + 2.0:
                    continue
                gap = s - msg_ts
                if gap <= 90.0:
                    with self._lock:
                        bot_rows = self._conn.execute(
                            """
                            SELECT created_at FROM messages
                            WHERE thread_id = ? AND sender = 'bot'
                              AND created_at > ? AND created_at < ?
                            """,
                            (target_tid, msg_ts, s - 2.0),
                        ).fetchall()
                    has_intervening = False
                    prev_s, prev_f = (
                        (windows[idx - 1][0], windows[idx - 1][1])
                        if idx > 0
                        else (None, None)
                    )
                    for br in bot_rows:
                        bts = float(br["created_at"])
                        in_prev = (
                            prev_s is not None
                            and prev_f is not None
                            and (prev_s - 2.0) <= bts <= (prev_f + 60.0)
                        )
                        if not in_prev:
                            has_intervening = True
                            break
                    if not has_intervening:
                        matched_turn = turn
                        break
                if idx > 0:
                    for j in range(idx - 1, -1, -1):
                        sj, fj, _ = windows[j]
                        if sj - 2.0 <= msg_ts <= fj + 10.0:
                            chained = all(
                                (windows[k + 1][0] - windows[k][1]) <= 90.0
                                for k in range(j, idx)
                            )
                            if chained:
                                matched_turn = turn
                            break
                    if matched_turn is not None:
                        break

        if matched_turn is not None:
            return {
                "status": "timestamp",
                "turn": matched_turn,
                "message": eff_msg,
                "earliest_turn_at": earliest_turn_at,
            }
        return {
            "status": "unmatched",
            "turn": None,
            "message": eff_msg,
            "earliest_turn_at": earliest_turn_at,
        }

    def record_reaction_change(
        self,
        thread_id: int,
        message_id: int,
        *,
        added: Sequence[str] = (),
        removed: Sequence[str] = (),
        sender: str | None = None,
        preview: str | None = None,
        updated_at: float | None = None,
    ) -> dict[str, int]:
        """Buffer emoji reaction additions/removals for a topic, cancelling opposite pending actions."""
        raw_added = list(dict.fromkeys(e for e in added if isinstance(e, str) and e))
        raw_removed = list(dict.fromkeys(e for e in removed if isinstance(e, str) and e))
        both = set(raw_added) & set(raw_removed)
        added_list = [e for e in raw_added if e not in both]
        removed_list = [e for e in raw_removed if e not in both]
        if not added_list and not removed_list:
            return {"stored": 0, "cancelled": 0}

        tid = int(thread_id)
        mid = int(message_id)
        base_ts = float(updated_at) if updated_at is not None else time.time()
        stored = 0
        cancelled = 0
        seq_idx = 0

        with self._lock:
            for action, emojis in (("removed", removed_list), ("added", added_list)):
                for emoji in emojis:
                    row = self._conn.execute(
                        """
                        SELECT action FROM pending_reactions
                        WHERE thread_id = ? AND message_id = ? AND emoji = ?
                        """,
                        (tid, mid, emoji),
                    ).fetchone()
                    if row is not None and str(row["action"]) != action:
                        self._conn.execute(
                            """
                            DELETE FROM pending_reactions
                            WHERE thread_id = ? AND message_id = ? AND emoji = ?
                            """,
                            (tid, mid, emoji),
                        )
                        cancelled += 1
                    else:
                        ts = base_ts + (seq_idx * 1e-6)
                        self._conn.execute(
                            """
                            INSERT INTO pending_reactions (
                                thread_id, message_id, emoji, action, sender, preview, updated_at
                            )
                            VALUES (?, ?, ?, ?, ?, ?, ?)
                            ON CONFLICT(thread_id, message_id, emoji) DO UPDATE SET
                                action = excluded.action,
                                sender = COALESCE(excluded.sender, pending_reactions.sender),
                                preview = COALESCE(excluded.preview, pending_reactions.preview),
                                updated_at = excluded.updated_at
                            """,
                            (tid, mid, emoji, action, sender, preview, ts),
                        )
                        stored += 1
                    seq_idx += 1

            self._conn.execute(
                """
                DELETE FROM pending_reactions
                WHERE thread_id = ? AND rowid NOT IN (
                    SELECT rowid FROM pending_reactions
                    WHERE thread_id = ?
                    ORDER BY updated_at DESC, rowid DESC
                    LIMIT ?
                )
                """,
                (tid, tid, MAX_PENDING_REACTIONS_PER_TOPIC),
            )
            self._conn.commit()
        return {"stored": stored, "cancelled": cancelled}

    def list_pending_reactions(self, thread_id: int) -> list[dict[str, Any]]:
        """Return buffered emoji reaction changes for a topic in chronological order."""
        with self._lock:
            rows = self._conn.execute(
                """
                SELECT thread_id, message_id, emoji, action, sender, preview, updated_at
                FROM pending_reactions
                WHERE thread_id = ?
                ORDER BY updated_at ASC, rowid ASC
                """,
                (int(thread_id),),
            ).fetchall()
        return [
            {
                "thread_id": int(r["thread_id"]),
                "message_id": int(r["message_id"]),
                "emoji": str(r["emoji"]),
                "action": str(r["action"]),
                "sender": str(r["sender"]) if r["sender"] is not None else None,
                "preview": str(r["preview"]) if r["preview"] is not None else None,
                "updated_at": float(r["updated_at"]),
            }
            for r in rows
        ]

    def pop_pending_reactions(self, thread_id: int) -> list[dict[str, Any]]:
        """Atomically fetch and clear all buffered emoji reactions for a topic."""
        tid = int(thread_id)
        with self._lock:
            items = self.list_pending_reactions(tid)
            if items:
                self._conn.execute(
                    "DELETE FROM pending_reactions WHERE thread_id = ?", (tid,)
                )
                self._conn.commit()
            return items

    def clear_pending_reactions(self, thread_id: int) -> int:
        """Delete all buffered emoji reactions for a topic and return the count removed."""
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM pending_reactions WHERE thread_id = ?", (int(thread_id),)
            )
            self._conn.commit()
            return int(cur.rowcount or 0)
