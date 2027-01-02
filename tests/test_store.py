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

from agy_bridge.core.store import (  # noqa: E402
    MAX_MESSAGES_PER_TOPIC,
    MAX_PENDING_REACTIONS_PER_TOPIC,
    SessionStore,
)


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

    def test_turn_costs_record_summarize_and_latest(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            store = SessionStore(Path(td) / "sessions.db")
            try:
                store.upsert_topic(1, "/ws/general", label="General")
                store.upsert_topic(42, "/ws/news", label="News")

                # Completely empty call is skipped
                self.assertIsNone(
                    store.record_turn_cost(
                        thread_id=1,
                        conversation_id="c1",
                        kind="prompt",
                        model="gemini-4-neon",
                        status="CANCELLED",
                        duration_s=1.0,
                        total_tokens=None,
                        token_usage=None,
                        cost_usd=None,
                    )
                )

                # Multi-model exact Orchestrator row (recent, topic 1, session c1)
                store.record_turn_cost(
                    thread_id=1,
                    conversation_id="c1",
                    kind="prompt",
                    model="gemini-pro-orchestrator-neon",
                    status="SUCCESS",
                    duration_s=12.5,
                    total_tokens=300_000,
                    token_usage={"input": 30_000, "cache_read": 260_000, "output": 10_000, "thinking": 4_000, "total": 300_000},
                    cost_usd={
                        "pricing_model": "gemini-4-neon+gemini-4-hydrogen",
                        "input_usd": 0.06,
                        "cache_read_usd": 0.02,
                        "output_usd": 0.09,
                        "thinking_usd": 0.04,
                        "total_usd": 0.17,
                        "estimated": False,
                        "by_model": [
                            {"model": "gemini-4-neon", "steps": 1, "input": 10_000, "cache_read": 100_000, "output": 2_000, "total": 112_000, "input_usd": 0.03, "cache_read_usd": 0.015, "output_usd": 0.03, "total_usd": 0.075},
                            {"model": "gemini-4-hydrogen", "steps": 2, "input": 20_000, "cache_read": 160_000, "output": 8_000, "total": 188_000, "input_usd": 0.03, "cache_read_usd": 0.005, "output_usd": 0.06, "total_usd": 0.095},
                        ],
                    },
                    finished_at=10_000.0,
                )
                # Older fallback estimated row (outside 24h window if since_ts=9_000, topic 42)
                store.record_turn_cost(
                    thread_id=42,
                    conversation_id="c2",
                    kind="prompt",
                    model="gemini-pro-orchestrator-neon",
                    status="SUCCESS",
                    duration_s=5.0,
                    total_tokens=100_000,
                    token_usage={"input": 50_000, "cache_read": 40_000, "output": 10_000, "thinking": 0, "total": 100_000},
                    cost_usd={
                        "pricing_model": "gemini-4-neon+gemini-4-hydrogen",
                        "input_usd": 0.10,
                        "cache_read_usd": 0.005,
                        "output_usd": 0.10,
                        "thinking_usd": 0.0,
                        "total_usd": 0.205,
                        "min_usd": 0.15,
                        "max_usd": 0.26,
                        "estimated": True,
                    },
                    finished_at=5_000.0,
                )

                recent = store.summarize_costs(since_ts=9_000.0)
                self.assertEqual(recent["turns"], 1)
                self.assertFalse(recent["any_estimated"])
                self.assertAlmostEqual(recent["total_usd"], 0.17, places=6)
                self.assertEqual([m["model"] for m in recent["by_model"]], ["gemini-4-hydrogen", "gemini-4-neon"])
                self.assertEqual([t["label"] for t in recent["by_topic"]], ["General"])

                all_sum = store.summarize_costs()
                self.assertEqual(all_sum["turns"], 2)
                self.assertTrue(all_sum["any_estimated"])
                self.assertAlmostEqual(all_sum["total_usd"], 0.375, places=6)
                self.assertAlmostEqual(all_sum["min_usd"], 0.32, places=6)
                self.assertAlmostEqual(all_sum["max_usd"], 0.43, places=6)
                self.assertEqual([t["label"] for t in all_sum["by_topic"]], ["News", "General"])

                sess = store.summarize_costs(thread_id=1, conversation_id="c1")
                self.assertEqual(sess["turns"], 1)
                self.assertAlmostEqual(sess["total_usd"], 0.17, places=6)

                latest_t1 = store.get_latest_turn_cost(thread_id=1)
                assert latest_t1 is not None
                self.assertFalse(latest_t1["estimated"])
                self.assertEqual(len(latest_t1["by_model"]), 2)
                self.assertIsNone(store.get_latest_turn_cost(thread_id=999))
            finally:
                store.close()

    def test_pending_reactions_reconciliation_persistence_and_cap(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "sessions.db"
            store = SessionStore(db_path)
            try:
                res_add = store.record_reaction_change(
                    42, 100, added=["👍"], sender="bot", preview="First reply", updated_at=10.0
                )
                self.assertEqual(res_add, {"stored": 1, "cancelled": 0})
            finally:
                store.close()

            # Persists across reopening DB
            store = SessionStore(db_path)
            try:
                rows = store.list_pending_reactions(42)
                self.assertEqual(len(rows), 1)
                self.assertEqual(rows[0]["emoji"], "👍")
                self.assertEqual(rows[0]["action"], "added")
                self.assertEqual(rows[0]["sender"], "bot")
                self.assertEqual(rows[0]["preview"], "First reply")

                # Add then remove same emoji cancels cleanly
                store.record_reaction_change(
                    42, 101, added=["😂"], sender="bot", preview="Joke", updated_at=11.0
                )
                res_cancel = store.record_reaction_change(
                    42, 101, removed=["😂"], sender="bot", preview="Joke", updated_at=12.0
                )
                self.assertEqual(res_cancel, {"stored": 0, "cancelled": 1})

                # Swap 👍 -> ❤ while 👍 is pending cancels 👍 and stores ❤
                res_swap = store.record_reaction_change(
                    42, 100, added=["❤"], removed=["👍"], sender="bot", preview="First reply", updated_at=13.0
                )
                self.assertEqual(res_swap, {"stored": 1, "cancelled": 1})
                rows = store.list_pending_reactions(42)
                self.assertEqual([(r["message_id"], r["emoji"], r["action"]) for r in rows], [(100, "❤", "added")])

                # Same emoji in both added & removed is a no-op
                self.assertEqual(
                    store.record_reaction_change(42, 100, added=["🔥"], removed=["🔥"]),
                    {"stored": 0, "cancelled": 0},
                )

                # Pop returns rows and empties DB; subsequent remove of delivered ❤ is stored; re-add cancels removal
                popped = store.pop_pending_reactions(42)
                self.assertEqual(len(popped), 1)
                self.assertEqual(store.list_pending_reactions(42), [])
                res_rem = store.record_reaction_change(
                    42, 100, removed=["❤"], sender="bot", preview="First reply", updated_at=14.0
                )
                self.assertEqual(res_rem, {"stored": 1, "cancelled": 0})
                self.assertEqual(store.list_pending_reactions(42)[0]["action"], "removed")
                res_readd = store.record_reaction_change(
                    42, 100, added=["❤"], sender="bot", preview="First reply", updated_at=15.0
                )
                self.assertEqual(res_readd, {"stored": 0, "cancelled": 1})
                self.assertEqual(store.list_pending_reactions(42), [])

                # clear_pending_reactions only clears target topic
                store.record_reaction_change(42, 200, added=["👍"], sender="bot", preview="A", updated_at=16.0)
                store.record_reaction_change(99, 201, added=["🔥"], sender="bot", preview="B", updated_at=17.0)
                self.assertEqual(store.clear_pending_reactions(42), 1)
                self.assertEqual(store.list_pending_reactions(42), [])
                self.assertEqual(len(store.list_pending_reactions(99)), 1)

                # Per-topic cap trims oldest rows
                for i in range(MAX_PENDING_REACTIONS_PER_TOPIC + 5):
                    store.record_reaction_change(
                        42, 300 + i, added=["👍"], sender="bot", preview=f"m{i}", updated_at=100.0 + i
                    )
                capped = store.list_pending_reactions(42)
                self.assertEqual(len(capped), MAX_PENDING_REACTIONS_PER_TOPIC)
                self.assertEqual(capped[0]["message_id"], 305)
                self.assertEqual(capped[-1]["message_id"], 300 + MAX_PENDING_REACTIONS_PER_TOPIC + 4)
            finally:
                store.close()

    def test_turn_cost_linking_and_timestamp_resolution(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "sessions.db"
            store = SessionStore(db_path)
            try:
                store.upsert_topic(10, "/ws/t10", label="Test")

                def _add_msg(
                    mid: int,
                    sender: str,
                    preview: str,
                    created_at: float,
                    *,
                    turn_cost_id: int | None = None,
                ) -> None:
                    store.record_message(
                        mid,
                        10,
                        sender,
                        preview,
                        kind="text",
                        full_text=preview,
                        sent_at=created_at,
                        turn_cost_id=turn_cost_id,
                    )
                    store._conn.execute(
                        "UPDATE messages SET created_at = ? WHERE message_id = ?",
                        (created_at, mid),
                    )
                    store._conn.commit()

                # Turn 1: [1000..1020] prompt
                t1 = store.record_turn_cost(
                    thread_id=10,
                    conversation_id="c1",
                    kind="prompt",
                    model="gemini-4-neon",
                    status="SUCCESS",
                    duration_s=20.0,
                    total_tokens=100_000,
                    token_usage={"input": 80_000, "cache_read": 10_000, "output": 10_000, "thinking": 0, "total": 100_000},
                    cost_usd={"pricing_model": "gemini-4-neon", "input_usd": 0.24, "cache_read_usd": 0.0015, "output_usd": 0.15, "thinking_usd": 0.0, "total_usd": 0.3915, "estimated": False},
                    finished_at=1020.0,
                )
                assert t1 is not None
                # Turn 2: [1040..1070] compact (20s gap after Turn 1)
                t2 = store.record_turn_cost(
                    thread_id=10,
                    conversation_id="c1",
                    kind="compact",
                    model="gemini-4-neon",
                    status="SUCCESS",
                    duration_s=30.0,
                    total_tokens=50_000,
                    token_usage={"input": 40_000, "cache_read": 0, "output": 10_000, "thinking": 0, "total": 50_000},
                    cost_usd={"pricing_model": "gemini-4-neon", "input_usd": 0.12, "cache_read_usd": 0.0, "output_usd": 0.15, "thinking_usd": 0.0, "total_usd": 0.27, "estimated": False},
                    finished_at=1070.0,
                )
                assert t2 is not None
                # Turn 3: [1080..1100] prompt (10s after Turn 2)
                t3 = store.record_turn_cost(
                    thread_id=10,
                    conversation_id="c1",
                    kind="prompt",
                    model="gemini-helium",
                    status="SUCCESS",
                    duration_s=20.0,
                    total_tokens=20_000,
                    token_usage={"input": 15_000, "cache_read": 0, "output": 5_000, "thinking": 0, "total": 20_000},
                    cost_usd={"pricing_model": "gemini-helium", "input_usd": 0.0225, "cache_read_usd": 0.0, "output_usd": 0.0375, "thinking_usd": 0.0, "total_usd": 0.06, "estimated": False},
                    finished_at=1100.0,
                )
                assert t3 is not None

                # Exact linking via record_message + conflict preservation + link_messages_to_turn_cost
                _add_msg(1, "bot", "exact direct", 5000.0, turn_cost_id=t1)
                store.record_message(1, 10, "bot", "exact edited", kind="text", full_text="exact edited", edited=True)
                self.assertEqual((store.get_message_ref(1) or {})["turn_cost_id"], t1)
                res_exact = store.resolve_turn_cost_for_message(10, 1)
                self.assertEqual(res_exact["status"], "exact")
                self.assertEqual(res_exact["turn"]["id"], t1)

                _add_msg(2, "user", "linked user", 900.0)
                self.assertEqual(store.link_messages_to_turn_cost(t2, [2, 2, -1, 0, True]), 1)
                got_t2 = store.get_turn_cost_by_id(t2)
                assert got_t2 is not None
                self.assertEqual(got_t2["kind"], "compact")
                self.assertEqual(store.resolve_turn_cost_for_message(10, 2)["status"], "exact")
                self.assertEqual(store.resolve_turn_cost_for_message(10, 2)["turn"]["id"], t2)

                # Tier 2 timestamp checks
                _add_msg(10, "user", "prompt within 90s cold start", 950.0)
                r = store.resolve_turn_cost_for_message(10, 10)
                self.assertEqual((r["status"], r["turn"]["id"]), ("timestamp", t1))

                _add_msg(11, "bot", "mid-turn update", 1010.0)
                r = store.resolve_turn_cost_for_message(10, 11)
                self.assertEqual((r["status"], r["turn"]["id"]), ("timestamp", t1))

                _add_msg(12, "bot", "post-turn artifact within 60s without bleeding into t2", 1035.0)
                r = store.resolve_turn_cost_for_message(10, 12)
                self.assertEqual((r["status"], r["turn"]["id"]), ("timestamp", t1))

                _add_msg(13, "user (bridge command)", "/compact@GummyAgyBot", 1038.0)
                r = store.resolve_turn_cost_for_message(10, 13)
                self.assertEqual((r["status"], r["turn"]["id"]), ("timestamp", t2))

                _add_msg(14, "user", "queued during active compact", 1055.0)
                r = store.resolve_turn_cost_for_message(10, 14)
                self.assertEqual((r["status"], r["turn"]["id"]), ("timestamp", t3))

                _add_msg(15, "bot (ipc)", "inside turn 3", 1090.0)
                r = store.resolve_turn_cost_for_message(10, 15)
                self.assertEqual((r["status"], r["turn"]["id"]), ("timestamp", t3))

                _add_msg(16, "bot (ipc)", "standalone alert", 1200.0)
                self.assertEqual(store.resolve_turn_cost_for_message(10, 16)["status"], "unmatched")

                _add_msg(17, "bot (bridge)", "status card", 1010.0)
                self.assertEqual(store.resolve_turn_cost_for_message(10, 17)["status"], "not_a_turn")

                _add_msg(18, "user (bridge command)", "/usage@GummyAgyBot", 1010.0)
                self.assertEqual(store.resolve_turn_cost_for_message(10, 18)["status"], "not_a_turn")

                # Pre-tracking prompt with intervening untracked bot reply stays unmatched
                _add_msg(19, "user", "old prompt", 920.0)
                _add_msg(20, "bot", "old reply", 940.0)
                self.assertEqual(store.resolve_turn_cost_for_message(10, 19)["status"], "unmatched")

                # Unrecorded message fallback uses supplied sent_at/sender
                r_fb = store.resolve_turn_cost_for_message(
                    10, 999, fallback_sent_at=1088.0, fallback_sender="bot", fallback_preview="hello"
                )
                self.assertEqual((r_fb["status"], r_fb["turn"]["id"]), ("timestamp", t3))
            finally:
                store.close()

    def test_weekly_quota_reset_persistence_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            db_path = Path(td) / "sessions.db"
            store = SessionStore(db_path)
            try:
                self.assertIsNone(store.get_weekly_quota_reset())
                store.set_weekly_quota_reset(
                    group="Gemini Models",
                    reset_ts=1798956842.0,
                    reset_iso="2027-01-03T06:14:02Z",
                    observed_at=1798780000.0,
                )
                got = store.get_weekly_quota_reset()
                self.assertEqual(
                    got,
                    {
                        "group": "Gemini Models",
                        "reset_ts": 1798956842.0,
                        "reset_iso": "2027-01-03T06:14:02Z",
                        "observed_at": 1798780000.0,
                    },
                )
            finally:
                store.close()

            store = SessionStore(db_path)
            try:
                reopened = store.get_weekly_quota_reset()
                assert reopened is not None
                self.assertEqual(reopened["reset_iso"], "2027-01-03T06:14:02Z")

                for bad in (
                    "not-json",
                    "[]",
                    '{"group": "", "reset_ts": 100, "reset_iso": "2027-01-03T06:14:02Z"}',
                    '{"group": "Gemini Models", "reset_ts": true, "reset_iso": "2027-01-03T06:14:02Z"}',
                    '{"group": "Gemini Models", "reset_ts": 0, "reset_iso": "2027-01-03T06:14:02Z"}',
                    '{"group": "Gemini Models", "reset_ts": 100, "reset_iso": " "}',
                ):
                    store.set_meta("weekly_quota_reset", bad)
                    self.assertIsNone(store.get_weekly_quota_reset(), f"Expected None for {bad!r}")
            finally:
                store.close()

    def test_topic_context_persistence_migration_and_clearing(self) -> None:
        import sqlite3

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
                    model_spec TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                )
                """
            )
            conn.execute(
                "INSERT INTO topics VALUES (7, '/tmp/ws7', 'conv-a', 'Dev', NULL, 1.0, 1.0)"
            )
            conn.commit()
            conn.close()

            store = SessionStore(db_path)
            try:
                t = store.get_topic(7)
                assert t is not None
                self.assertIsNone(t["context_used"])
                self.assertIsNone(t["context_size"])
                self.assertIsNone(t["context_updated_at"])

                store.set_topic_context(7, used=52_000, size=1_048_576, updated_at=123.5)
                t = store.get_topic(7)
                assert t is not None
                self.assertEqual(t["context_used"], 52_000)
                self.assertEqual(t["context_size"], 1_048_576)
                self.assertEqual(t["context_updated_at"], 123.5)

                # preserve_size=True clears used without wiping size
                store.set_topic_context(7, used=None, size=None, updated_at=130.0, preserve_size=True)
                t = store.get_topic(7)
                assert t is not None
                self.assertIsNone(t["context_used"])
                self.assertEqual(t["context_size"], 1_048_576)

                # Same conversation_id keeps context; switching clears it
                store.set_topic_context(7, used=80_000, size=1_048_576, updated_at=140.0)
                store.set_conversation_id(7, "conv-a")
                self.assertEqual(store.get_topic(7)["context_used"], 80_000)  # type: ignore[index]

                store.set_conversation_id(7, "conv-b")
                t = store.get_topic(7)
                assert t is not None
                self.assertIsNone(t["context_used"])
                self.assertIsNone(t["context_size"])
                self.assertIsNone(t["context_updated_at"])

                # clear_conversation_id also resets context
                store.set_topic_context(7, used=12_345, size=200_000, updated_at=150.0)
                store.clear_conversation_id(7)
                t = store.get_topic(7)
                assert t is not None
                self.assertIsNone(t["conversation_id"])
                self.assertIsNone(t["context_used"])
                self.assertIsNone(t["context_size"])
                self.assertIsNone(t["context_updated_at"])

                with self.assertRaises(ValueError):
                    store.set_topic_context(7, used=-1, size=100)
                with self.assertRaises(ValueError):
                    store.set_topic_context(7, used=True, size=100)  # type: ignore[arg-type]
            finally:
                store.close()


if __name__ == "__main__":
    unittest.main()
