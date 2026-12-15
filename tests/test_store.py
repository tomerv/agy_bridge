"""Unit tests for store.py (SQLite persistence, migrations, and file tokens)."""

from __future__ import annotations

import sqlite3
import sys
import tempfile
import unittest
from pathlib import Path

BRIDGE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BRIDGE_DIR))
TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))
from _test_logging import configure_test_logging  # noqa: E402

configure_test_logging()

from agy_bridge.core.store import MAX_MESSAGES_PER_TOPIC, SessionStore  # noqa: E402


class StoreTest(unittest.TestCase):
    def test_topic_lifecycle_labels_and_conversations(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = SessionStore(Path(td) / "sessions.db")
            try:
                t1 = store.upsert_topic(1, "/ws/general")
                self.assertEqual(t1["label"], "General")
                self.assertIsNone(t1["conversation_id"])

                t42 = store.upsert_topic(42, "/ws/topic_42", label="Coding")
                self.assertEqual(t42["label"], "Coding")

                store.set_conversation_id(42, "conv-123")
                self.assertEqual(store.get_topic(42)["conversation_id"], "conv-123")

                store.update_label(42, "Backend")
                self.assertEqual(store.get_topic(42)["label"], "Backend")
                self.assertEqual(store.find_topic_by_label("#backend")["thread_id"], 42)
                self.assertIsNone(store.find_topic_by_label("nonexistent"))

                store.clear_conversation_id(42)
                self.assertIsNone(store.get_topic(42)["conversation_id"])
                self.assertEqual([t["thread_id"] for t in store.list_topics()], [1, 42])
            finally:
                store.close()

    def test_model_spec_round_trip_and_corrupt_json_recovery(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "sessions.db"
            store = SessionStore(db_path)
            try:
                store.upsert_topic(10, "/ws/topic_10")
                spec = {"label": "Orchestrator: Neon", "model": "gemini-pro-orchestrator-neon"}
                store.set_topic_model(10, spec)
                self.assertEqual(store.get_topic_model(10), spec)

                # Simulate corrupt JSON directly in SQLite.
                store._conn.execute(
                    "UPDATE topics SET model_spec = '{broken' WHERE thread_id = 10"
                )
                store._conn.commit()
                self.assertIsNone(store.get_topic_model(10))
            finally:
                store.close()

    def test_meta_and_file_token_pruning(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = SessionStore(Path(td) / "sessions.db")
            try:
                self.assertEqual(store.get_meta("missing", "fallback"), "fallback")
                store.set_meta("last_update_id", "999")
                self.assertEqual(store.get_meta("last_update_id"), "999")
                store.delete_meta("last_update_id")
                self.assertIsNone(store.get_meta("last_update_id"))

                tokens = [store.register_file_token(42, f"f_{i}.png") for i in range(210)]
                self.assertIsNone(store.resolve_file_token(tokens[0]))
                self.assertEqual(store.resolve_file_token(tokens[-1]), (42, "f_209.png"))

                store.record_message(1001, 42, "bot", "Deployed  multi\nline summary")
                ref = store.get_message_ref(1001)
                self.assertIsNotNone(ref)
                self.assertEqual(ref["thread_id"], 42)
                self.assertEqual(ref["sender"], "bot")
                self.assertEqual(ref["preview"], "Deployed multi line summary")
                self.assertIsNone(store.get_message_ref(9999))
            finally:
                store.close()

    def test_legacy_db_migration_adds_model_spec(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "legacy.db"
            conn = sqlite3.connect(str(db_path))
            conn.execute(
                """
                CREATE TABLE topics (
                    thread_id INTEGER PRIMARY KEY,
                    workspace_dir TEXT NOT NULL,
                    conversation_id TEXT,
                    label TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            conn.execute(
                "INSERT INTO topics VALUES (1, '/tmp/general', 'c1', 'General', 1.0, 1.0)"
            )
            conn.commit()
            conn.close()

            store = SessionStore(db_path)
            try:
                topic = store.get_topic(1)
                self.assertIsNotNone(topic)
                self.assertIsNone(topic["model_spec"])
                store.set_topic_model(1, {"label": "TestModel", "model": "m1"})
                self.assertEqual(store.get_topic_model(1)["model"], "m1")
            finally:
                store.close()

    def test_active_turns_and_topic_queues_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "sessions.db"
            store = SessionStore(db_path)
            try:
                snap = {Path("/tmp/a.png"): (123456, 42)}
                store.upsert_active_turn(
                    42,
                    kind="prompt",
                    prompt="build report",
                    steered=False,
                    dispatched=False,
                    outbox_snap=snap,
                    resume_count=0,
                )
                store.set_active_turn_status_msg_id(42, 901)
                store.mark_active_turn_dispatched(42)
                rows = store.list_active_turns()
                self.assertEqual(len(rows), 1)
                row = rows[0]
                self.assertEqual(row["thread_id"], 42)
                self.assertEqual(row["kind"], "prompt")
                self.assertEqual(row["prompt"], "build report")
                self.assertFalse(row["steered"])
                self.assertTrue(row["dispatched"])
                self.assertEqual(row["status_msg_id"], 901)
                self.assertEqual(row["outbox_snap"], snap)
                self.assertEqual(row["resume_count"], 0)

                store.bump_active_turn_resume(42, 2)
                row2 = store.list_active_turns()[0]
                self.assertEqual(row2["resume_count"], 2)
                self.assertIsNone(row2["status_msg_id"])

                q_items = [{"kind": "compact", "text": "", "steered": False}]
                store.set_topic_queue(42, q_items)
                self.assertEqual(store.list_topic_queues(), {42: q_items})

                store.set_topic_queue(42, [])
                self.assertEqual(store.list_topic_queues(), {})

                store.clear_active_turn(42)
                self.assertEqual(store.list_active_turns(), [])
            finally:
                store.close()

    def test_quota_holds_round_trip(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = SessionStore(Path(td) / "sessions.db")
            try:
                snap = {Path("/tmp/out.pdf"): (999, 128)}
                store.upsert_quota_hold(
                    61,
                    kind="prompt",
                    prompt="build widget",
                    steered=False,
                    had_work=False,
                    outbox_snap=snap,
                    quota_group="Gemini Models",
                    reset_at=1700000100.0,
                    auto_resume=False,
                    retry_count=1,
                    notice_msg_id=501,
                    reason_text="⚠ Individual quota reached. Resets in 10m.",
                    source_msgs=[{"msg_id": 701, "text": "build widget"}],
                    text_prefix="Prefix:\n",
                )
                hold = store.get_quota_hold(61)
                self.assertIsNotNone(hold)
                assert hold is not None
                self.assertEqual(hold["thread_id"], 61)
                self.assertEqual(hold["prompt"], "build widget")
                self.assertFalse(hold["steered"])
                self.assertFalse(hold["had_work"])
                self.assertEqual(hold["outbox_snap"], snap)
                self.assertEqual(hold["quota_group"], "Gemini Models")
                self.assertFalse(hold["auto_resume"])
                self.assertEqual(hold["retry_count"], 1)
                self.assertEqual(hold["notice_msg_id"], 501)
                self.assertEqual(hold["source_msgs"], [{"msg_id": 701, "text": "build widget"}])
                self.assertEqual(hold["text_prefix"], "Prefix:\n")

                store.update_quota_hold_prompt(
                    61,
                    prompt="Prefix:\nbuild super widget",
                    source_msgs=[{"msg_id": 701, "text": "build super widget"}],
                    text_prefix="Prefix:\n",
                )
                hold_edited = store.get_quota_hold(61)
                assert hold_edited is not None
                self.assertEqual(hold_edited["prompt"], "Prefix:\nbuild super widget")
                self.assertEqual(
                    hold_edited["source_msgs"],
                    [{"msg_id": 701, "text": "build super widget"}],
                )

                store.set_quota_hold_auto_resume(61, True)
                hold2 = store.get_quota_hold(61)
                assert hold2 is not None
                self.assertTrue(hold2["auto_resume"])
                self.assertEqual(hold2["notice_msg_id"], 501)

                store.set_quota_hold_auto_resume(61, False, notice_msg_id=502)
                hold3 = store.get_quota_hold(61)
                assert hold3 is not None
                self.assertFalse(hold3["auto_resume"])
                self.assertEqual(hold3["notice_msg_id"], 502)

                self.assertEqual(len(store.list_quota_holds()), 1)
                store.clear_quota_hold(61)
                self.assertIsNone(store.get_quota_hold(61))
                self.assertEqual(store.list_quota_holds(), [])
            finally:
                store.close()

    def test_quota_holds_schema_migration_adds_source_msgs_json(self) -> None:
        import sqlite3

        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "legacy.db"
            conn = sqlite3.connect(str(db_path))
            conn.executescript(
                """
                CREATE TABLE topics (
                    thread_id INTEGER PRIMARY KEY,
                    workspace_dir TEXT NOT NULL,
                    conversation_id TEXT,
                    label TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE quota_holds (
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
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                INSERT INTO quota_holds VALUES (
                    61, 'prompt', 'legacy', 0, 0, NULL, NULL, 1700000100.0, 0, 0, 12, 'reason', 1.0, 1.0
                );
                """
            )
            conn.commit()
            conn.close()

            store = SessionStore(db_path)
            try:
                hold = store.get_quota_hold(61)
                self.assertIsNotNone(hold)
                assert hold is not None
                self.assertEqual(hold["source_msgs"], [])
                self.assertIsNone(hold["text_prefix"])
                store.update_quota_hold_prompt(
                    61,
                    prompt="updated legacy",
                    source_msgs=[{"msg_id": 88, "text": "updated legacy"}],
                )
                hold2 = store.get_quota_hold(61)
                assert hold2 is not None
                self.assertEqual(hold2["source_msgs"], [{"msg_id": 88, "text": "updated legacy"}])
            finally:
                store.close()

    def test_legacy_messages_migration_and_backfill(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "legacy_msgs.db"
            conn = sqlite3.connect(str(db_path))
            conn.executescript(
                """
                CREATE TABLE topics (
                    thread_id INTEGER PRIMARY KEY,
                    workspace_dir TEXT NOT NULL,
                    conversation_id TEXT,
                    label TEXT NOT NULL,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE TABLE messages (
                    message_id INTEGER PRIMARY KEY,
                    thread_id INTEGER NOT NULL,
                    sender TEXT NOT NULL,
                    preview TEXT NOT NULL,
                    created_at REAL NOT NULL
                );
                INSERT INTO messages VALUES (11, 42, 'user', 'legacy msg', 1700000500.0);
                """
            )
            conn.commit()
            conn.close()

            store = SessionStore(db_path)
            try:
                cols = {
                    str(r["name"])
                    for r in store._conn.execute("PRAGMA table_info(messages)").fetchall()
                }
                for expected in (
                    "kind",
                    "filename",
                    "full_text",
                    "media_group_id",
                    "reply_to_message_id",
                    "sent_at",
                    "edited_at",
                    "deleted_at",
                    "copied_from_id",
                ):
                    self.assertIn(expected, cols)

                idx_names = {
                    str(r["name"])
                    for r in store._conn.execute("PRAGMA index_list(messages)").fetchall()
                }
                self.assertIn("idx_messages_thread_msg", idx_names)

                ref = store.get_message_ref(11)
                self.assertIsNotNone(ref)
                assert ref is not None
                self.assertEqual(ref["sent_at"], 1700000500.0)
                self.assertEqual(store.list_messages(thread_id=42)[0]["preview"], "legacy msg")
            finally:
                store.close()

    def test_message_metadata_edit_preservation_and_per_topic_retention(self) -> None:
        self.assertEqual(MAX_MESSAGES_PER_TOPIC, 5000)
        with tempfile.TemporaryDirectory() as td:
            store = SessionStore(Path(td) / "sessions.db")
            try:
                store.record_message(
                    100,
                    42,
                    "user",
                    "line 1 line 2",
                    kind="document",
                    filename="notes.txt",
                    full_text="line 1\nline 2",
                    media_group_id="mg-1",
                    reply_to_message_id=99,
                    sent_at=1000.0,
                )
                orig = store.get_message_ref(100)
                assert orig is not None
                orig_created = orig["created_at"]

                store.record_message(
                    100,
                    42,
                    "user",
                    "edited line 1 edited line 2",
                    full_text="edited line 1\nedited line 2",
                    edited=True,
                    edited_at=2000.0,
                )
                updated = store.get_message_ref(100)
                assert updated is not None
                self.assertEqual(updated["created_at"], orig_created)
                self.assertEqual(updated["sent_at"], 1000.0)
                self.assertEqual(updated["edited_at"], 2000.0)
                self.assertEqual(updated["kind"], "document")
                self.assertEqual(updated["filename"], "notes.txt")
                self.assertEqual(updated["media_group_id"], "mg-1")
                self.assertEqual(updated["reply_to_message_id"], 99)
                self.assertEqual(updated["full_text"], "edited line 1\nedited line 2")

                for mid in range(1, 9):
                    store.record_message(mid, 10, "user", f"t10 #{mid}", max_per_topic=5)
                for mid in range(101, 104):
                    store.record_message(mid, 20, "bot", f"t20 #{mid}", max_per_topic=5)

                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=10, limit=None)],
                    [4, 5, 6, 7, 8],
                )
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=20, limit=None)],
                    [101, 102, 103],
                )
            finally:
                store.close()

    def test_list_messages_filtering_search_pagination_and_soft_delete(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = SessionStore(Path(td) / "sessions.db")
            try:
                store.record_message(10, 42, "user", "שלום עולם", kind="text", full_text="שלום עולם", sent_at=100.0)
                store.record_message(11, 42, "user (bridge command)", "/status", kind="text", full_text="/status", sent_at=110.0)
                store.record_message(12, 42, "bot", "Reply alpha", kind="text", full_text="Reply alpha", sent_at=120.0)
                store.record_message(13, 42, "bot (ipc)", "[file: 01.mp3]", kind="audio", filename="01.mp3", sent_at=130.0)
                store.record_message(14, 42, "bot (ipc)", "[file: 02.mp3]", kind="audio", filename="02.mp3", sent_at=140.0)
                store.record_message(15, 42, "user", "Latest שיר", kind="text", full_text="Latest שיר", sent_at=150.0)
                store.record_message(16, 99, "bot (bridge)", "Other topic alpha", kind="text", full_text="Other topic alpha", sent_at=160.0)

                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, limit=2)],
                    [14, 15],
                )
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, before_id=14, limit=2)],
                    [12, 13],
                )
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, after_id=11, limit=2)],
                    [12, 13],
                )
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, sender="user", limit=None)],
                    [10, 11, 15],
                )
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, sender="bot", limit=None)],
                    [12, 13, 14],
                )
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, sender="bot (ipc)", limit=None)],
                    [13, 14],
                )
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, kind="audio", limit=None)],
                    [13, 14],
                )
                # Search runs before limit so older matches are still found.
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, search="שלום", limit=1)],
                    [10],
                )
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=None, search="ALPHA", limit=None)],
                    [12, 16],
                )

                marked = store.mark_messages_deleted([12, 14], deleted_at=500.0)
                self.assertEqual(marked, 2)
                self.assertEqual(
                    [m["message_id"] for m in store.list_messages(thread_id=42, limit=None)],
                    [10, 11, 13, 15],
                )
                with_del = store.list_messages(thread_id=42, include_deleted=True, limit=None)
                self.assertEqual([m["message_id"] for m in with_del], [10, 11, 12, 13, 14, 15])
                self.assertEqual(with_del[2]["deleted_at"], 500.0)
            finally:
                store.close()

    def test_duplicate_labels_and_list_topics_with_stats(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = SessionStore(Path(td) / "sessions.db")
            try:
                store.upsert_topic(10, "/ws/topic_10", label="Album")
                store.upsert_topic(20, "/ws/topic_20", label="album")
                store.upsert_topic(30, "/ws/topic_30", label="Notes")
                store.record_message(1, 10, "user", "a")
                store.record_message(2, 10, "bot", "b")
                store.mark_messages_deleted([2], deleted_at=900.0)

                matches = store.find_topics_by_label("ALBUM")
                self.assertEqual([m["thread_id"] for m in matches], [10, 20])

                stats = {t["thread_id"]: t for t in store.list_topics_with_stats()}
                self.assertEqual(set(stats), {10, 20, 30})
                self.assertEqual(stats[10]["message_count"], 2)
                self.assertEqual(stats[10]["live_message_count"], 1)
                self.assertEqual(stats[10]["oldest_msg_id"], 1)
                self.assertEqual(stats[10]["newest_msg_id"], 1)
                self.assertEqual(stats[30]["message_count"], 0)
                self.assertIsNone(stats[30]["oldest_msg_id"])
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
