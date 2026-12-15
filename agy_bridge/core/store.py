"""SQLite-backed persistent state for topic sessions, models, offsets, and file tokens."""

from __future__ import annotations

import json
import secrets
import sqlite3
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

MAX_MESSAGES_PER_TOPIC = 5000
MAX_FULL_TEXT_CHARS = 4096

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

    def _init_schema(self) -> None:
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS topics (
                thread_id INTEGER PRIMARY KEY,
                workspace_dir TEXT NOT NULL,
                conversation_id TEXT,
                label TEXT NOT NULL,
                model_spec TEXT,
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
                copied_from_id INTEGER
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
                auto_resume INTEGER NOT NULL DEFAULT 0,
                retry_count INTEGER NOT NULL DEFAULT 0,
                notice_msg_id INTEGER,
                reason_text TEXT NOT NULL,
                source_msgs_json TEXT,
                created_at REAL NOT NULL,
                updated_at REAL NOT NULL
            );
            """
        )
        cols = {
            str(r["name"])
            for r in self._conn.execute("PRAGMA table_info(topics)").fetchall()
        }
        if "model_spec" not in cols:
            self._conn.execute("ALTER TABLE topics ADD COLUMN model_spec TEXT")
        qh_cols = {
            str(r["name"])
            for r in self._conn.execute("PRAGMA table_info(quota_holds)").fetchall()
        }
        if "source_msgs_json" not in qh_cols:
            self._conn.execute(
                "ALTER TABLE quota_holds ADD COLUMN source_msgs_json TEXT"
            )
        msg_cols = {
            str(r["name"])
            for r in self._conn.execute("PRAGMA table_info(messages)").fetchall()
        }
        for col_name, col_type in _MESSAGE_EXTRA_COLUMNS:
            if col_name not in msg_cols:
                self._conn.execute(
                    f"ALTER TABLE messages ADD COLUMN {col_name} {col_type}"
                )
        self._conn.execute(
            "UPDATE messages SET sent_at = created_at WHERE sent_at IS NULL"
        )
        self._conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_messages_thread_msg ON messages (thread_id, message_id)"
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
        return {
            "thread_id": int(row["thread_id"]),
            "workspace_dir": str(row["workspace_dir"]),
            "conversation_id": row["conversation_id"],
            "label": str(row["label"]),
            "model_spec": model_spec,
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
        default_label = "General" if tid == 1 else f"Topic {tid}"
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

    def set_conversation_id(self, thread_id: int, conversation_id: str) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE topics SET conversation_id = ?, updated_at = ? WHERE thread_id = ?",
                (conversation_id, now, int(thread_id)),
            )
            self._conn.commit()

    def clear_conversation_id(self, thread_id: int) -> None:
        now = time.time()
        with self._lock:
            self._conn.execute(
                "UPDATE topics SET conversation_id = NULL, updated_at = ? WHERE thread_id = ?",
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
                    sent_at, edited_at, deleted_at, copied_from_id
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, NULL, ?)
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
                    copied_from_id = COALESCE(excluded.copied_from_id, messages.copied_from_id)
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
        ids = sorted(
            {
                int(mid)
                for mid in message_ids
                if not isinstance(mid, bool) and int(mid) > 0
            }
        )
        if not ids:
            return {}
        out: dict[int, dict[str, Any]] = {}
        with self._lock:
            for idx in range(0, len(ids), 500):
                chunk = ids[idx : idx + 500]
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
        ids = sorted(
            {
                int(mid)
                for mid in message_ids
                if not isinstance(mid, bool) and int(mid) > 0
            }
        )
        if not ids:
            return 0
        ts = float(deleted_at) if deleted_at is not None else time.time()
        updated = 0
        with self._lock:
            for idx in range(0, len(ids), 500):
                chunk = ids[idx : idx + 500]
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
            mids = sorted(
                {
                    int(mid)
                    for mid in message_ids
                    if not isinstance(mid, bool) and int(mid) > 0
                }
            )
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
        auto_resume: bool = False,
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
