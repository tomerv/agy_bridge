"""Unit tests for workspace_mgr.py."""

from __future__ import annotations

import os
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

from agy_bridge.core.workspace import (  # noqa: E402
    GENERAL_THREAD_ID,
    WorkspaceManager,
    default_topic_label,
    resolve_topic_label,
)


class WorkspaceManagerTest(unittest.TestCase):
    def test_normalize_and_workspace_paths(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            wm = WorkspaceManager(td)
            for raw in (None, "", 0, "0", 1, "1", "general", "General"):
                self.assertEqual(wm.normalize_thread_id(raw), GENERAL_THREAD_ID)
            self.assertEqual(wm.normalize_thread_id("42"), 42)
            self.assertEqual(wm.workspace_for_thread(1), Path(td) / "general")
            self.assertEqual(wm.workspace_for_thread(42), Path(td) / "topic_42")

            self.assertEqual(wm.thread_id_from_cwd(Path(td) / "general"), 1)
            self.assertEqual(wm.thread_id_from_cwd(Path(td) / "topic_42" / "sub"), 42)
            self.assertIsNone(wm.thread_id_from_cwd(Path(td)))
            self.assertIsNone(wm.thread_id_from_cwd(Path(td) / "topic_notnum"))
            self.assertIsNone(wm.thread_id_from_cwd("/tmp"))

            self.assertEqual(default_topic_label(1), "General")
            self.assertEqual(default_topic_label(0), "General")
            self.assertEqual(default_topic_label(None), "General")  # type: ignore[arg-type]
            self.assertEqual(default_topic_label(42), "Topic 42")
            self.assertEqual(resolve_topic_label(42, "  News  "), "News")
            self.assertEqual(resolve_topic_label(42, "   "), "Topic 42")
            self.assertEqual(resolve_topic_label(1, None), "General")

    def test_ensure_workspace_creates_shared_agents_symlink_and_independent_memory(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            wm = WorkspaceManager(td)
            ws1 = wm.ensure_workspace(1, "General")
            ws42 = wm.ensure_workspace(42, "Coding")

            shared = (Path(td) / "AGENTS.md").resolve()
            self.assertTrue(shared.is_file())
            text = shared.read_text(encoding="utf-8")
            self.assertIn("Do **not** edit `AGENTS.md`", text)
            self.assertIn("inbox/", text)
            self.assertIn("outbox/", text)
            self.assertIn("agy-tg", text)
            self.assertIn("bridge.sock", text)
            self.assertIn("Do not use links to local files", text)
            self.assertIn(".mp3", text)
            self.assertIn("create-topic", text)
            self.assertIn("copy-messages", text)
            self.assertIn("delete-messages", text)
            self.assertIn("agy-tg messages", text)
            self.assertIn("agy-tg topics", text)
            self.assertIn("sessions.db", text)
            self.assertIn("explicit request or confirmation", text)

            self.assertTrue((ws1 / "AGENTS.md").is_symlink())
            self.assertEqual((ws1 / "AGENTS.md").resolve(), shared)
            self.assertTrue((ws42 / "AGENTS.md").is_symlink())
            self.assertEqual((ws42 / "AGENTS.md").resolve(), shared)

            (ws1 / "MEMORY.md").write_text("custom memory 1", encoding="utf-8")
            wm.ensure_workspace(1)
            self.assertEqual((ws1 / "MEMORY.md").read_text(encoding="utf-8"), "custom memory 1")
            self.assertFalse((ws42 / "MEMORY.md").is_symlink())

    def test_inbox_sanitization_and_collision_suffixes(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            wm = WorkspaceManager(td)
            ws = wm.ensure_workspace(1)
            self.assertEqual(wm.sanitize_filename("../../evil name?.txt"), "evil_name_.txt")
            self.assertEqual(wm.sanitize_filename("..."), "upload.bin")

            p1 = wm.save_inbox_file(ws, "notes.txt", b"first")
            p2 = wm.save_inbox_file(ws, "notes.txt", b"second")
            self.assertEqual(p1.name, "notes.txt")
            self.assertEqual(p2.name, "notes_1.txt")
            self.assertEqual(p2.read_bytes(), b"second")

    def test_outbox_snapshot_diff_exclude_sent_and_listing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            wm = WorkspaceManager(td)
            ws = wm.ensure_workspace(1)
            out = ws / "outbox"
            unchanged = out / "old.txt"
            unchanged.write_bytes(b"old")
            before = wm.snapshot_outbox(ws)

            # New valid, nested, empty, and hidden files
            (out / "sub").mkdir()
            f_new = out / "sub" / "report.pdf"
            f_new.write_bytes(b"%PDF")
            f_sent = out / "early.png"
            f_sent.write_bytes(b"PNG")
            (out / "empty.txt").write_bytes(b"")
            (out / ".hidden.png").write_bytes(b"hidden")

            st_sent = f_sent.stat()
            diff = wm.diff_outbox(
                ws, before, exclude_sent={(f_sent.resolve(), st_sent.st_mtime_ns)}
            )
            self.assertEqual(diff, [f_new.resolve()])

            # Listing sorts newest first and respects limit
            os.utime(unchanged, (1000, 1000))
            listed = wm.list_recent_outbox(ws, limit=2)
            self.assertEqual(len(listed), 2)
            self.assertNotIn(".hidden.png", [x[0] for x in listed])


if __name__ == "__main__":
    unittest.main()
