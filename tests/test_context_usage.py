"""Unit tests for conversation context-window tracking and transcript breakdown."""

from __future__ import annotations

import json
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

from agy_bridge.agy.context_usage import (  # noqa: E402
    discover_tracked_files,
    infer_auto_compact_ceiling,
    infer_context_window,
    inspect_conversation_context,
    read_latest_transcript_context,
    resolve_context_status,
)


def _write_jsonl(path: Path, rows: list[dict]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8") as fh:
        for row in rows:
            fh.write(json.dumps(row) + "\n")


class ContextUsageTests(unittest.TestCase):
    def test_infer_window_and_ceiling(self) -> None:
        self.assertEqual(infer_context_window("gemini-4-neon-high"), (1_048_576, True))
        self.assertEqual(infer_context_window("gemini-pro-orchestrator-neon"), (1_048_576, True))
        self.assertEqual(infer_context_window("claude-opus-5-5-high"), (200_000, True))
        self.assertEqual(
            infer_context_window(
                None,
                {"orchestrator": {"planner": "Claude Opus 5.5 (High)", "executor": "Claude Sonnet 5.5"}},
            ),
            (200_000, True),
        )
        self.assertEqual(infer_context_window(None, None), (None, True))

        self.assertEqual(infer_auto_compact_ceiling(1_048_576, "gemini-4-neon-high"), 524_288)
        self.assertEqual(infer_auto_compact_ceiling(200_000, "claude-opus-5-5-high"), None)
        self.assertEqual(infer_auto_compact_ceiling(1_048_576, "claude-sonnet-5-5"), None)

    def test_read_latest_transcript_context_states(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            brain = Path(td) / "brain"
            self.assertIsNone(read_latest_transcript_context(brain, "missing"))

            # Normal conversation
            t1 = brain / "conv-norm" / ".system_generated" / "logs" / "transcript.jsonl"
            _write_jsonl(
                t1,
                [
                    {"step_index": 1, "type": "USER_INPUT", "content": "hi"},
                    {
                        "step_index": 2,
                        "type": "PLANNER_RESPONSE",
                        "model": "gemini-4-neon-medium",
                        "input_tokens": 20_000,
                        "cache_read_tokens": 30_000,
                        "output_tokens": 1_234,
                    },
                    {"step_index": 3, "type": "GENERIC", "content": "tool output with \"CHECKPOINT\" word"},
                ],
            )
            tail = read_latest_transcript_context(brain, "conv-norm")
            assert tail is not None
            self.assertFalse(tail.just_compacted)
            self.assertEqual(tail.used, 51_234)
            self.assertEqual(tail.model, "gemini-4-neon-medium")
            self.assertEqual(tail.last_step_index, 3)

            # Just compacted (CHECKPOINT after last PLANNER_RESPONSE)
            t2 = brain / "conv-cp" / ".system_generated" / "logs" / "transcript.jsonl"
            _write_jsonl(
                t2,
                [
                    {
                        "step_index": 10,
                        "type": "PLANNER_RESPONSE",
                        "model": "gemini-4-neon-high",
                        "input_tokens": 250_000,
                        "cache_read_tokens": 0,
                        "output_tokens": 500,
                    },
                    {
                        "step_index": 11,
                        "type": "CHECKPOINT",
                        "created_at": "2027-01-02T07:47:24Z",
                        "output_tokens": 4_189,
                        "content": "summary " * 100,
                    },
                ],
            )
            tail_cp = read_latest_transcript_context(brain, "conv-cp")
            assert tail_cp is not None
            self.assertTrue(tail_cp.just_compacted)
            self.assertIsNone(tail_cp.used)
            self.assertEqual(tail_cp.checkpoint_tokens, 4_189)

    def test_multi_checkpoint_false_positive_and_sum_invariant(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            brain = root / "brain"
            ws = root / "ws"
            ws.mkdir()
            (ws / "AGENTS.md").write_text("r" * 4000, encoding="utf-8")
            (ws / "MEMORY.md").write_text("m" * 2000, encoding="utf-8")
            cid = "conv-multi"
            tfull = brain / cid / ".system_generated" / "logs" / "transcript_full.jsonl"
            _write_jsonl(
                tfull,
                [
                    {"step_index": 1, "type": "USER_INPUT", "content": "old turn"},
                    {"step_index": 2, "type": "CHECKPOINT", "created_at": "2027-01-01T00:00:00Z", "output_tokens": 2_000, "content": "cp1"},
                    {"step_index": 3, "type": "USER_INPUT", "content": "middle"},
                    {"step_index": 4, "type": "CHECKPOINT", "created_at": "2027-01-02T07:47:24Z", "output_tokens": 4_000, "content": "x" * 1000},
                    {"step_index": 5, "type": "USER_INPUT", "content": "u" * 350},
                    {
                        "step_index": 6,
                        "type": "PLANNER_RESPONSE",
                        "model": "gemini-pro-orchestrator-neon",
                        "input_tokens": 25_000,
                        "cache_read_tokens": 0,
                        "output_tokens": 1_000,
                        "content": "Let me inspect.",
                        "thinking": "t" * 500,
                        "tool_calls": [{"name": "run_command", "args": {"cmd": "echo hi"}}],
                    },
                    {
                        "step_index": 7,
                        "type": "GENERIC",
                        "content": 'output literally contains {"type": "CHECKPOINT"} text',
                    },
                    {"step_index": 8, "type": "SYSTEM_MESSAGE", "content": "s" * 400},
                    {
                        "step_index": 9,
                        "type": "PLANNER_RESPONSE",
                        "model": "gemini-pro-orchestrator-neon",
                        "input_tokens": 10_000,
                        "cache_read_tokens": 50_000,
                        "output_tokens": 503,
                        "content": "Done." * 50,
                        "thinking": "z" * 300,
                    },
                ],
            )
            bd = inspect_conversation_context(
                brain_dir=brain,
                conversation_id=cid,
                workspace_dir=ws,
                live_context=(60_503, 1_048_576, 2000.0),
                home_dir=root / "home",
                settings_path=root / "settings.json",
            )
            self.assertEqual(bd.checkpoint_count, 2)
            self.assertEqual(bd.last_checkpoint_at, "2027-01-02T07:47:24Z")
            self.assertEqual(bd.last_checkpoint_summary_tokens, 4_000)
            self.assertEqual(bd.steps_since_checkpoint, 5)
            self.assertEqual(bd.user_messages_count, 1)
            self.assertEqual(bd.agent_responses_count, 2)
            self.assertEqual(bd.tool_calls_count, 1)
            self.assertEqual(bd.system_messages_count, 1)
            self.assertTrue(bd.has_transcript_breakdown)
            self.assertEqual(bd.used, 60_503)
            self.assertEqual(bd.size, 1_048_576)
            self.assertEqual(bd.free, 1_048_576 - 60_503)
            self.assertEqual(bd.auto_compact_ceiling, 524_288)
            self.assertFalse(bd.just_compacted)
            bucket_sum = (
                bd.system_and_tools_tokens
                + bd.rules_tokens
                + bd.checkpoint_buffer_tokens
                + bd.user_messages_tokens
                + bd.agent_responses_tokens
                + bd.tool_calls_tokens
                + bd.system_messages_tokens
            )
            self.assertEqual(bucket_sum, bd.used)

    def test_compacted_overrides_stale_live_but_busy_prefers_live(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            brain = root / "brain"
            ws = root / "ws"
            ws.mkdir()
            cid = "conv-cp-stale"
            tfull = brain / cid / ".system_generated" / "logs" / "transcript_full.jsonl"
            _write_jsonl(
                tfull,
                [
                    {"step_index": 1, "type": "CHECKPOINT", "created_at": "2027-01-02T08:00:00Z", "output_tokens": 3_200, "content": "sum"},
                ],
            )
            bd_idle = inspect_conversation_context(
                brain_dir=brain,
                conversation_id=cid,
                workspace_dir=ws,
                live_context=(255_660, 1_048_576, 3000.0),
                cached_used=255_660,
                cached_size=1_048_576,
                cached_updated_at=2999.0,
                turn_busy=False,
                home_dir=root / "home",
                settings_path=root / "settings.json",
            )
            self.assertTrue(bd_idle.just_compacted)
            self.assertIsNone(bd_idle.used)
            self.assertEqual(bd_idle.used_source, "compacted")
            self.assertEqual(bd_idle.size, 1_048_576)
            self.assertEqual(bd_idle.checkpoint_buffer_tokens, 3_200)

            bd_busy = inspect_conversation_context(
                brain_dir=brain,
                conversation_id=cid,
                workspace_dir=ws,
                live_context=(42_000, 1_048_576, 3001.0),
                turn_busy=True,
                home_dir=root / "home",
                settings_path=root / "settings.json",
            )
            self.assertFalse(bd_busy.just_compacted)
            self.assertEqual(bd_busy.used, 42_000)
            self.assertEqual(bd_busy.used_source, "acp_live")

            status_idle = resolve_context_status(
                live_context=(255_660, 1_048_576, 3000.0),
                tail_context=read_latest_transcript_context(brain, cid),
                turn_busy=False,
            )
            assert status_idle is not None
            self.assertTrue(status_idle.just_compacted)
            self.assertIsNone(status_idle.used)

    def test_discover_tracked_files_dedup_artifacts_skills_and_mcp(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            home = root / "home"
            ws = root / "ws"
            brain = root / "brain"
            cid = "conv-files"
            ws.mkdir()
            shared_agents = root / "shared_AGENTS.md"
            shared_agents.write_text("a" * 800, encoding="utf-8")
            os.symlink(shared_agents, ws / "AGENTS.md")
            # Symlink pointing to same resolved file in .agents/rules should dedup
            rules_dir = ws / ".agents" / "rules"
            rules_dir.mkdir(parents=True)
            os.symlink(shared_agents, rules_dir / "dup.md")
            (rules_dir / "extra.md").write_text("e" * 400, encoding="utf-8")
            (ws / "MEMORY.md").write_text("m" * 600, encoding="utf-8")

            conv_dir = brain / cid
            conv_dir.mkdir(parents=True)
            (conv_dir / "notes.md").write_text("n" * 1200, encoding="utf-8")
            (conv_dir / ".hidden").write_text("h" * 100, encoding="utf-8")
            (conv_dir / "scratch").mkdir()
            (conv_dir / "scratch" / "tmp.txt").write_text("t" * 100, encoding="utf-8")

            s1 = home / ".gemini" / "antigravity-cli" / "builtin" / "skills" / "alpha" / "SKILL.md"
            s1.parent.mkdir(parents=True)
            s1.write_text("skill", encoding="utf-8")
            s2 = ws / ".agents" / "skills" / "beta" / "SKILL.md"
            s2.parent.mkdir(parents=True)
            s2.write_text("skill", encoding="utf-8")

            mcp_cfg = home / ".gemini" / "antigravity-cli" / "mcp_config.json"
            mcp_cfg.write_text(
                json.dumps(
                    {
                        "mcpServers": {
                            "zeta": {"command": "z"},
                            "off": {"command": "o", "disabled": True},
                        }
                    }
                ),
                encoding="utf-8",
            )
            settings = home / ".gemini" / "antigravity-cli" / "settings.json"
            settings.write_text(
                json.dumps({"mcpServers": {"alpha": {"command": "a"}, "zeta": {"command": "z"}}}),
                encoding="utf-8",
            )

            rules, wfiles, artifacts, skills_count, mcp = discover_tracked_files(
                ws, brain, cid, home_dir=home, settings_path=settings
            )
            self.assertEqual([r.label for r in rules], ["AGENTS.md", ".agents/rules/extra.md"])
            self.assertEqual([w.label for w in wfiles], ["MEMORY.md"])
            self.assertEqual([a.label for a in artifacts], ["notes.md"])
            self.assertEqual(skills_count, 2)
            self.assertEqual(mcp, ("alpha", "zeta"))

            # Empty session returns clean placeholder breakdown
            empty_bd = inspect_conversation_context(
                brain_dir=brain,
                conversation_id=None,
                workspace_dir=ws,
                model_spec={"model": "gemini-4-neon-medium"},
                home_dir=home,
                settings_path=settings,
            )
            self.assertIsNone(empty_bd.conversation_id)
            self.assertEqual(empty_bd.size, 1_048_576)
            self.assertTrue(empty_bd.size_estimated)
            self.assertEqual(empty_bd.auto_compact_ceiling, 524_288)
            self.assertEqual(empty_bd.rules_tokens, 300)


if __name__ == "__main__":
    unittest.main()
