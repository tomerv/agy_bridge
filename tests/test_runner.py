"""Unit tests for agy_runner.py."""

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

from agy_bridge.agy.runner import (  # noqa: E402
    AgyRunner,
    TurnProgressTracker,
    _build_child_env,
    _extract_thinking_summary,
    _summarize_tool,
)


class AgyRunnerTest(unittest.IsolatedAsyncioTestCase):
    def test_summarize_tool_and_child_env(self) -> None:
        cmd_summary = _summarize_tool(
            {"tool_name": "run_command", "tool_info": {"parameters": {"CommandLine": "echo secret_bash"}}}
        )[0]
        self.assertEqual(cmd_summary, "⚙️ Running shell command...")
        self.assertNotIn("secret_bash", cmd_summary)
        self.assertNotIn("run_command", cmd_summary)

        summary_msg, _ = _summarize_tool(
            {"tool_name": "run_command", "tool_info": {"parameters": {"toolSummary": "Run unit test suite"}}}
        )
        self.assertEqual(summary_msg, "⚙️ Run unit test suite")

        read_msg, _ = _summarize_tool({"tool_name": "read_file", "tool_info": {"parameters": {"Path": "/a/b.py"}}})
        self.assertEqual(read_msg, "🔍 Reading `b.py`")

        edit_msg, _ = _summarize_tool({"tool_name": "edit_file", "tool_info": {"parameters": {"Path": "/src/app.py"}}})
        self.assertEqual(edit_msg, "✏️ Editing `app.py`")

        write_msg, _ = _summarize_tool({"tool_name": "write_file", "tool_info": {"parameters": {"Path": "/x/AGENTS.template.md"}}})
        self.assertEqual(write_msg, "✏️ Writing `AGENTS.template.md`")

        list_msg, _ = _summarize_tool({"tool_name": "list_dir", "tool_info": {"parameters": {"DirectoryPath": "/x/bridge"}}})
        self.assertEqual(list_msg, "📂 Listing `bridge/`")

        bt_msg, _ = _summarize_tool({"tool_name": "read_file", "tool_info": {"parameters": {"Path": "/x/a`b.md"}}})
        self.assertEqual(bt_msg, "🔍 Reading `` a`b.md ``")

        url_msg, _ = _summarize_tool({"tool_name": "read_url_content", "tool_info": {"parameters": {"Url": "https://example.com/a"}}})
        self.assertEqual(url_msg, "🌐 Reading `example.com`")

        wf_msg, _ = _summarize_tool({"tool_name": "run_workflow", "tool_info": {"parameters": {"ScriptPath": "/x/run.py"}}})
        self.assertEqual(wf_msg, "⚙️ Running run workflow (`run.py`)")

        web_msg, _ = _summarize_tool({"tool_name": "search_web", "tool_info": {"parameters": {"query": "debian 13 kernel"}}})
        self.assertEqual(web_msg, "🌐 Searching web: debian 13 kernel")

        sub_msg, _ = _summarize_tool({"tool_name": "invoke_subagent", "tool_info": {"parameters": {"Role": "Database Debugger"}}})
        self.assertEqual(sub_msg, "🤖 Working with subagent: Database Debugger")

        exit_msg, _ = _summarize_tool({"tool_name": "exit_plan_mode"})
        self.assertIn("Plan ready", exit_msg)
        enter_msg, _ = _summarize_tool({"tool_name": "enter_plan_mode"})
        self.assertIn("updating plan", enter_msg)

        step_msg, steps = _summarize_tool(
            {
                "tool_name": "update_steps",
                "tool_info": {
                    "parameters": {
                        "steps": [
                            {"title": "Inspect host", "status": "done"},
                            {"title": "Build report", "status": "in_progress"},
                            {"title": "Verify output", "status": "pending"},
                        ]
                    }
                },
            }
        )
        self.assertEqual(
            step_msg,
            "📋 **Steps (1/3)**\n✅ Inspect host\n🔄 **Build report**\n⬜ Verify output",
        )
        nested_msg, _ = _summarize_tool(
            {"tool_name": "run_command", "tool_info": {"parameters": {"toolSummary": "Execute query"}}},
            active_steps=steps,
        )
        self.assertEqual(
            nested_msg,
            "📋 **Steps (1/3)**\n✅ Inspect host\n🔄 **Build report**\n⬜ Verify output\n\n→ ⚙️ Execute query",
        )
        multi_msg, _ = _summarize_tool(
            {
                "tool_name": "update_steps",
                "tool_info": {
                    "parameters": {
                        "steps": [
                            {"title": "Prepare environment", "status": "done"},
                            {"title": "Edit backend", "status": "in_progress"},
                            {"title": "Edit frontend", "status": "in_progress"},
                            {"title": "Legacy migration", "status": "skipped"},
                            {"title": "Old lint", "status": "failed"},
                            {"title": "Final deploy", "status": "pending"},
                        ]
                    }
                },
            }
        )
        self.assertEqual(
            multi_msg,
            "📋 **Steps (2/6)**\n"
            "✅ Prepare environment\n"
            "🔄 **Edit backend**\n"
            "🔄 **Edit frontend**\n"
            "⏭️ Legacy migration\n"
            "❌ Old lint\n"
            "⬜ Final deploy",
        )

        os.environ["TELEGRAM_BOT_TOKEN"] = "secret"
        try:
            env = _build_child_env(42, Path("/tmp/ws"), Path("/tmp/bridge.sock"))
            self.assertNotIn("TELEGRAM_BOT_TOKEN", env)
            self.assertEqual(env["AGY_TOPIC_ID"], "42")
            self.assertEqual(env["AGY_WORKSPACE_DIR"], "/tmp/ws")
            self.assertEqual(env["AGY_BRIDGE_SOCK"], "/tmp/bridge.sock")
            self.assertIn("/home/agy/.local/bin", env["PATH"].split(":"))
        finally:
            os.environ.pop("TELEGRAM_BOT_TOKEN", None)

    async def test_run_turn_usage_and_models(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ws = root / "ws"
            ws.mkdir()
            fake_agy = root / "fake-agy"
            fake_agy.write_text(
                """#!/usr/bin/env python3
import json, sys

args = sys.argv[1:]
if args[0] == "models":
    print("\\x1b[2K\\rFetching available models...\\rgemini-4-neon-high  Gemini 4 Neon (High)")
    print("claude-opus-5-5-high  Claude Opus 5.5 (High)")
    sys.exit(0)

prompt = args[args.index("-p") + 1]
if prompt == "/usage":
    data = {
        "description": "d",
        "groups": [
            {
                "name": "Gemini Models",
                "buckets": [
                    {"id": "g-5h", "window": "5h", "remaining_fraction": 0.42, "reset_time": "2026-11-24T23:00:00Z"},
                    {"id": "g-wk", "window": "weekly", "remaining_fraction": 0.88, "reset_time": "2026-11-30T20:00:00Z"},
                ],
            },
            {
                "name": "Claude and GPT models",
                "buckets": [
                    {"id": "3p-weekly", "window": "weekly", "remaining_fraction": 0, "reset_time": "2026-12-01T21:07:12Z"},
                    {"id": "3p-5h", "window": "5h", "disabled": True, "remaining_fraction": 1},
                ],
            },
        ],
    }
    if "--output-format" in args and args[args.index("--output-format") + 1] == "json":
        print(json.dumps({"conversation_id": "", "status": "SUCCESS", "command": {"name": "usage", "data": data}}))
    else:
        print(json.dumps({"event": "command_result", "command": {"name": "usage", "data": data}}))
    sys.exit(0)

if prompt == "FAIL_STDERR":
    print("fatal stderr line", file=sys.stderr)
    sys.exit(2)

if prompt == "FINE_PROGRESS":
    print(json.dumps({"event": "init", "conversation_id": "conv-fine"}))
    print(json.dumps({"event": "step_update", "step_update": {"step_type": "tool", "state": "ACTIVE", "tool_name": "run_command", "tool_info": {"parameters": {"toolSummary": "Check logs"}}}}))
    print(json.dumps({"event": "step_update", "step_update": {"step_type": "tool", "state": "DONE", "duration_seconds": 1.25, "tool_name": "run_command", "tool_info": {"parameters": {"toolSummary": "Check logs"}}}}))
    print(json.dumps({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "Part 1 "}}))
    print(json.dumps({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "Part 2"}}))
    print(json.dumps({"event": "result", "result": {"status": "SUCCESS"}}))
    sys.exit(0)

print("not json warning line")
print(json.dumps({"event": "init", "conversation_id": "conv-abc"}))
print(json.dumps({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "Thinking first"}}))
print(json.dumps({"event": "step_update", "step_update": {"step_type": "tool", "tool_name": "read_file", "tool_info": {"parameters": {"Path": "README.md"}}}}))
print(json.dumps({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "Final answer"}}))
print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "duration_seconds": 1.2, "usage": {"total_tokens": 99}}}))
""",
                encoding="utf-8",
            )
            fake_agy.chmod(0o755)
            runner = AgyRunner(agy_bin=str(fake_agy), extra_args=["--dangerously-skip-permissions"])

            models = await runner.list_models()
            self.assertEqual(
                models,
                [
                    ("gemini-4-neon-high", "Gemini 4 Neon (High)"),
                    ("claude-opus-5-5-high", "Claude Opus 5.5 (High)"),
                ],
            )

            usage = await runner.get_usage(cwd=ws)
            self.assertAlmostEqual(usage["groups"][0]["five_hour_pct"], 42.0)
            self.assertAlmostEqual(usage["groups"][0]["weekly_pct"], 88.0)
            self.assertFalse(usage["groups"][0]["five_hour_disabled"])
            self.assertFalse(usage["groups"][0]["weekly_disabled"])
            grp_3p = usage["groups"][1]
            self.assertTrue(grp_3p["five_hour_disabled"])
            self.assertIsNone(grp_3p["five_hour_pct"])
            self.assertIsNone(grp_3p["five_hour_reset"])
            self.assertFalse(grp_3p["weekly_disabled"])
            self.assertAlmostEqual(grp_3p["weekly_pct"], 0.0)
            self.assertAlmostEqual(grp_3p["min_pct"], 0.0)
            self.assertTrue(grp_3p["buckets"][1]["disabled"])

            raw_usage = await runner.get_usage_raw(cwd=ws)
            raw_obj = json.loads(raw_usage)
            self.assertTrue(raw_obj["command"]["data"]["groups"][1]["buckets"][1]["disabled"])

            seen_cids: list[str] = []
            progress: list[str] = []
            mid_turn: list[str] = []
            res = await runner.run_turn(
                prompt="hello",
                workspace_dir=ws,
                thread_id=1,
                model_spec={"model": "gemini-pro-orchestrator-neon", "orchestrator": {"planner": "P", "executor": "E"}},
                on_conversation_id=lambda cid: _async_append(seen_cids, cid),
                on_progress=lambda p: _async_append(progress, p),
                on_mid_turn_text=lambda m, _r="": _async_append(mid_turn, m),
            )
            self.assertEqual(res.conversation_id, "conv-abc")
            self.assertEqual(seen_cids, ["conv-abc"])
            self.assertEqual(res.final_text, "Final answer")
            self.assertEqual(res.delivered_mid_turn_count, 1)
            self.assertEqual(mid_turn, ["Thinking first"])
            self.assertEqual(res.total_tokens, 99)
            self.assertTrue(any("🔍 Reading `README.md`" in p for p in progress))
            self.assertTrue(any("✍️ Writing response..." in p for p in progress))

            fine_progress: list[str] = []
            fine_res = await runner.run_turn(
                prompt="FINE_PROGRESS",
                workspace_dir=ws,
                thread_id=1,
                on_progress=lambda p: _async_append(fine_progress, p),
            )
            self.assertEqual(fine_res.final_text, "Part 1 Part 2")
            self.assertEqual(fine_progress[0], "🧠 Thinking...")
            self.assertTrue(any("⚙️ Check logs" in p for p in fine_progress))
            self.assertTrue(any("✓ ⚙️ Check logs" in p and "🧠 Analyzing results..." in p for p in fine_progress))
            self.assertEqual(
                sum("✍️ Writing response..." in p for p in fine_progress),
                1,
            )
            self.assertNotIn("Part 1", "\n".join(fine_progress))

            fail_res = await runner.run_turn(prompt="FAIL_STDERR", workspace_dir=ws, thread_id=1)
            self.assertEqual(fail_res.status, "ERROR")
            self.assertIn("fatal stderr line", fail_res.error or "")

    async def test_usage_and_models_timeout_raises_descriptive_error_and_terminates_child(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ws = root / "ws"
            ws.mkdir()
            pid_file = root / "child.pid"
            slow_agy = root / "slow-agy"
            slow_agy.write_text(
                '#!/bin/sh\necho "$$" > "$SLOW_AGY_PID_FILE"\nexec sleep 30\n',
                encoding="utf-8",
            )
            slow_agy.chmod(0o755)
            runner = AgyRunner(agy_bin=str(slow_agy))

            prev_pid_file = os.environ.get("SLOW_AGY_PID_FILE")
            os.environ["SLOW_AGY_PID_FILE"] = str(pid_file)
            try:
                for call_coro, expected_prefix in (
                    (runner.get_usage(cwd=ws, timeout=0.15), "agy /usage timed out after 0.15s"),
                    (runner.get_usage_raw(cwd=ws, timeout=0.15), "agy /usage timed out after 0.15s"),
                    (runner.list_models(timeout=0.15), "agy models timed out after 0.15s"),
                ):
                    pid_file.unlink(missing_ok=True)
                    with self.assertRaises(TimeoutError) as cm:
                        await call_coro
                    self.assertIn(expected_prefix, str(cm.exception))
                    self.assertTrue(pid_file.exists(), "Slow subprocess did not record PID")
                    child_pid = int(pid_file.read_text(encoding="utf-8").strip())
                    with self.assertRaises(ProcessLookupError):
                        os.kill(child_pid, 0)
            finally:
                if prev_pid_file is None:
                    os.environ.pop("SLOW_AGY_PID_FILE", None)
                else:
                    os.environ["SLOW_AGY_PID_FILE"] = prev_pid_file

    async def test_transcript_tailer_recovers_tool_summary_and_thinking(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ws = root / "ws"
            ws.mkdir()
            brain = root / "brain"

            # Pre-existing transcript for a resumed conversation must NOT replay old entries.
            old_tpath = brain / "conv-resumed" / ".system_generated" / "logs" / "transcript.jsonl"
            old_tpath.parent.mkdir(parents=True, exist_ok=True)
            old_tpath.write_text(
                json.dumps(
                    {
                        "step_index": 1,
                        "type": "PLANNER_RESPONSE",
                        "thinking": "**Old turn thinking**\nShould never appear.",
                        "tool_calls": [
                            {
                                "name": "run_command",
                                "args": {"CommandLine": '"echo old"', "toolSummary": '"Old turn summary"'},
                            }
                        ],
                    }
                )
                + "\n",
                encoding="utf-8",
            )

            fake_agy = root / "fake-agy-transcript"
            fake_agy.write_text(
                f"""#!/usr/bin/env python3
import json, sys
from pathlib import Path

args = sys.argv[1:]
prompt = args[args.index("-p") + 1]
conv_arg = args[args.index("--conversation") + 1] if "--conversation" in args else None
brain = Path({str(brain)!r})

if conv_arg:
    tpath = brain / conv_arg / ".system_generated" / "logs" / "transcript.jsonl"
    print(json.dumps({{"event": "init", "conversation_id": conv_arg}}), flush=True)
    with tpath.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({{
            "step_index": 5,
            "type": "PLANNER_RESPONSE",
            "thinking": "Checking live logs after resume to diagnose error.",
            "tool_calls": [{{"name": "run_command", "args": {{"CommandLine": '"tail -n 20 app.log"', "toolSummary": '"Inspect recent app logs"'}}}}],
        }}) + "\\n")
    print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 5, "state": "DONE", "step_type": "agent_response"}}}}), flush=True)
    print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 6, "state": "ACTIVE", "step_type": "tool", "tool_name": "run_command", "tool_info": {{"parameters": {{"CommandLine": "tail -n 20 app.log"}}}}}}}}), flush=True)
    print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 6, "state": "DONE", "duration_seconds": 0.4, "step_type": "tool", "tool_name": "run_command", "tool_info": {{"parameters": {{"CommandLine": "tail -n 20 app.log"}}}}}}}}), flush=True)
    print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 7, "state": "DONE", "step_type": "agent_response", "text_delta": "Logs clean."}}}}), flush=True)
    print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS"}}}}), flush=True)
    sys.exit(0)

cid = "conv-fresh"
tpath = brain / cid / ".system_generated" / "logs" / "transcript.jsonl"
tpath.parent.mkdir(parents=True, exist_ok=True)
print(json.dumps({{"event": "init", "conversation_id": cid}}), flush=True)

tpath.write_text(json.dumps({{
    "step_index": 1,
    "type": "PLANNER_RESPONSE",
    "thinking": "I'm thinking through how to approach this.",
    "tool_calls": [{{"name": "run_command", "args": {{"CommandLine": '"curl ynet"', "toolSummary": '"Fetch Ynet homepage top headline"'}}}}],
}}) + "\\n", encoding="utf-8")
print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 1, "state": "DONE", "step_type": "agent_response"}}}}), flush=True)
print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 2, "state": "ACTIVE", "step_type": "tool", "tool_name": "run_command", "tool_info": {{"parameters": {{"CommandLine": "curl ynet"}}}}}}}}), flush=True)
print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 2, "state": "DONE", "duration_seconds": 0.6, "step_type": "tool", "tool_name": "run_command", "tool_info": {{"parameters": {{"CommandLine": "curl ynet"}}}}}}}}), flush=True)

with tpath.open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({{
        "step_index": 3,
        "type": "PLANNER_RESPONSE",
        "thinking": "**Summarizing headline**\\nExtracting the top news item for the user.",
        "tool_calls": [],
    }}) + "\\n")
print(json.dumps({{"event": "step_update", "step_update": {{"step_index": 3, "state": "DONE", "step_type": "agent_response", "text_delta": "Top headline ready."}}}}), flush=True)
print(json.dumps({{"event": "result", "result": {{"status": "SUCCESS"}}}}), flush=True)
""",
                encoding="utf-8",
            )
            fake_agy.chmod(0o755)
            runner = AgyRunner(agy_bin=str(fake_agy), brain_dir=brain)

            fresh_progress: list[str] = []
            res1 = await runner.run_turn(
                prompt="Fetch news",
                workspace_dir=ws,
                thread_id=1,
                on_progress=lambda p: _async_append(fresh_progress, p),
            )
            self.assertEqual(res1.final_text, "Top headline ready.")
            joined_fresh = "\n".join(fresh_progress)
            self.assertNotIn("I'm thinking through how to approach this", joined_fresh)
            self.assertTrue(any("⚙️ Fetch Ynet homepage top headline" in p for p in fresh_progress))
            self.assertTrue(any("✓ ⚙️ Fetch Ynet homepage top headline" in p for p in fresh_progress))

            resumed_progress: list[str] = []
            res2 = await runner.run_turn(
                prompt="Check logs",
                workspace_dir=ws,
                thread_id=1,
                conversation_id="conv-resumed",
                on_progress=lambda p: _async_append(resumed_progress, p),
            )
            self.assertEqual(res2.final_text, "Logs clean.")
            joined_resumed = "\n".join(resumed_progress)
            self.assertNotIn("Old turn thinking", joined_resumed)
            self.assertNotIn("Old turn summary", joined_resumed)
            self.assertTrue(any("⚙️ Inspect recent app logs" in p for p in resumed_progress))
            self.assertTrue(any("✓ ⚙️ Inspect recent app logs" in p for p in resumed_progress))

    def test_status_stream_buffering_and_no_truncation(self) -> None:
        tracker = TurnProgressTracker()

        # First thought chunk surfaces 🧠 Thinking... once; repeated chunks and raw text are suppressed.
        self.assertEqual(tracker.on_thought_chunk("Working on `AGENTS.md`...\n\n"), "🧠 Thinking...")
        self.assertIsNone(tracker.on_thought_chunk("More raw thought details"))
        self.assertIsNone(tracker.on_thought_summary("Any inner thought summary"))

        # update_steps renders all steps and is NOT duplicated into recent_tools.
        checklist = tracker.on_tool_event(
            {
                "tool_name": "update_steps",
                "tool_info": {
                    "parameters": {
                        "steps": [
                            {"title": "Audit code", "status": "done"},
                            {"title": "Update runner", "status": "in_progress"},
                            {"title": "Restart bridge", "status": "pending"},
                        ]
                    }
                },
            },
            tool_name="update_steps",
            args={
                "steps": [
                    {"title": "Audit code", "status": "done"},
                    {"title": "Update runner", "status": "in_progress"},
                    {"title": "Restart bridge", "status": "pending"},
                ]
            },
            tool_id="ts_1",
            is_done=True,
        )
        self.assertEqual(
            checklist,
            "📋 **Steps (1/3)**\n✅ Audit code\n🔄 **Update runner**\n⬜ Restart bridge",
        )
        self.assertEqual(tracker.recent_tools, [])

        # Subsequent thought chunk after a tool completion surfaces trail + 🧠 Thinking... once.
        tracker.on_tool_event(
            {"tool_name": "read_file", "tool_info": {"parameters": {"Path": "/x/app.py"}}},
            tool_name="read_file",
            args={"Path": "/x/app.py"},
            tool_id="t0",
            is_done=True,
        )
        self.assertEqual(
            tracker.on_thought_chunk("Inspecting next"),
            "📋 **Steps (1/3)**\n✅ Audit code\n🔄 **Update runner**\n⬜ Restart bridge\n\n✓ 🔍 Reading `app.py`\n→ 🧠 Thinking...",
        )
        self.assertIsNone(tracker.on_thought_chunk("Second thought chunk"))

        # Subsequent tool events compose checklist + tool trail without inner thoughts.
        tool_status = tracker.on_tool_event(
            {"tool_name": "read_file", "tool_info": {"parameters": {"Path": "/x/config.py"}}},
            tool_name="read_file",
            args={"Path": "/x/config.py"},
            tool_id="t1",
        )
        self.assertIsNotNone(tool_status)
        assert tool_status is not None
        self.assertIn("🔄 **Update runner**", tool_status)
        self.assertIn("⬜ Restart bridge", tool_status)
        self.assertIn("→ 🔍 Reading `config.py`", tool_status)

        # Text delta emits Writing response once (under checklist) and hides partial stream text.
        text_status = tracker.on_text_delta("First chunk ")
        self.assertIsNotNone(text_status)
        assert text_status is not None
        self.assertIn("🔄 **Update runner**", text_status)
        self.assertTrue(text_status.endswith("\n→ ✍️ Writing response..."))
        self.assertIsNone(tracker.on_text_delta("Second chunk"))
        self.assertEqual(tracker.final_text(), "First chunk Second chunk")

        # Long toolSummary, long grep query, and >2 completed tools are never cut off.
        long_summary = "Investigate " + ("subsystem_module " * 10).strip()
        long_sum_msg, _ = _summarize_tool(
            {"tool_name": "run_command", "tool_info": {"parameters": {"toolSummary": long_summary}}}
        )
        self.assertEqual(long_sum_msg, f"⚙️ {long_summary}")

        long_query = "symbol_" + ("part_" * 16).strip("_")
        long_grep_msg, _ = _summarize_tool(
            {"tool_name": "grep_search", "tool_info": {"parameters": {"Query": long_query}}}
        )
        self.assertEqual(long_grep_msg, f"🔍 Searching for `{long_query}`")

        tracker3 = TurnProgressTracker()
        done_msg = ""
        for idx in range(1, 5):
            fname = f"file_{idx}.py"
            done_msg = (
                tracker3.on_tool_event(
                    {"tool_name": "read_file", "tool_info": {"parameters": {"Path": f"/tmp/{fname}"}}},
                    tool_name="read_file",
                    args={"Path": f"/tmp/{fname}"},
                    tool_id=f"tc_{idx}",
                    is_done=True,
                )
                or ""
            )
        for idx in range(1, 5):
            self.assertIn(f"✓ 🔍 Reading `file_{idx}.py`", done_msg)

        # Explicit sanity check on _extract_thinking_summary retaining multiple lines and backticks.
        multi = _extract_thinking_summary("Line 1 with `foo.py`\n\nLine 2 with details\n\n\n\n")
        self.assertEqual(multi, "Line 1 with `foo.py`\n\nLine 2 with details")

        # Mid-turn text pop clears segment, resets chunk counter, and prevents final_text duplicate.
        tracker4 = TurnProgressTracker()
        self.assertEqual(tracker4.on_text_delta("Update 1"), "✍️ Writing response...")
        self.assertEqual(tracker4.pop_mid_turn_text(), "Update 1")
        self.assertEqual(tracker4.delivered_mid_turn_count, 1)
        self.assertEqual(tracker4.final_text(), "")
        self.assertEqual(tracker4.on_text_delta("Update 2"), "✍️ Writing response...")
        self.assertIsNone(tracker4.on_text_delta(" part b"))
        self.assertEqual(tracker4.pop_mid_turn_text(), "Update 2 part b")
        self.assertEqual(tracker4.delivered_mid_turn_count, 2)
        self.assertEqual(tracker4.final_text(), "")

    def test_plan_ready_and_first_steps_clear_research_tools(self) -> None:
        # 1. exit_plan_mode clears accumulated research tools and isn't added to recent_tools.
        tracker = TurnProgressTracker()
        tracker.on_tool_event(
            {"tool_name": "read_file", "tool_info": {"parameters": {"Path": "/x/a.py"}}},
            tool_name="read_file",
            args={"Path": "/x/a.py"},
            tool_id="r1",
            is_done=True,
        )
        tracker.on_tool_event(
            {"tool_name": "grep_search", "tool_info": {"parameters": {"Query": "foo"}}},
            tool_name="grep_search",
            args={"Query": "foo"},
            tool_id="g1",
            is_done=True,
        )
        self.assertEqual(len(tracker.recent_tools), 2)

        start_exit_status = tracker.on_tool_event(
            {"tool_name": "exit_plan_mode", "tool_info": {"parameters": {}}},
            tool_name="exit_plan_mode",
            args={},
            tool_id="ep1",
            is_done=False,
        )
        self.assertEqual(start_exit_status, "📋 Preparing plan...")
        self.assertEqual(tracker.recent_tools, [])
        self.assertIsNone(tracker.active_steps)

        done_exit_status = tracker.on_tool_event(
            {"tool_name": "exit_plan_mode", "tool_info": {"parameters": {}}},
            tool_name="exit_plan_mode",
            args={},
            tool_id="ep1",
            is_done=True,
        )
        self.assertEqual(done_exit_status, "📋 Plan ready — starting execution...")
        self.assertEqual(tracker.recent_tools, [])
        self.assertIsNone(tracker.active_steps)
        self.assertEqual(
            tracker.on_thought_chunk("Executor reasoning..."),
            "📋 Plan ready — starting execution...\n→ 🧠 Thinking...",
        )

        # 2. First update_steps also clears pre-plan research tools even without exit_plan_mode,
        # while subsequent update_steps calls preserve execution tools completed after steps appear.
        tracker2 = TurnProgressTracker()
        tracker2.on_tool_event(
            {"tool_name": "read_file", "tool_info": {"parameters": {"Path": "/x/a.py"}}},
            tool_name="read_file",
            args={"Path": "/x/a.py"},
            tool_id="r1",
            is_done=True,
        )
        tracker2.on_tool_event(
            {"tool_name": "grep_search", "tool_info": {"parameters": {"Query": "foo"}}},
            tool_name="grep_search",
            args={"Query": "foo"},
            tool_id="g1",
            is_done=True,
        )
        self.assertEqual(len(tracker2.recent_tools), 2)

        first_steps = [
            {"title": "Edit code", "status": "in_progress"},
            {"title": "Run tests", "status": "pending"},
        ]
        first_checklist = tracker2.on_tool_event(
            {"tool_name": "update_steps", "tool_info": {"parameters": {"steps": first_steps}}},
            tool_name="update_steps",
            args={"steps": first_steps},
            tool_id="us1",
            is_done=True,
        )
        self.assertEqual(tracker2.recent_tools, [])
        self.assertEqual(
            first_checklist,
            "📋 **Steps (0/2)**\n🔄 **Edit code**\n⬜ Run tests",
        )

        tracker2.on_tool_event(
            {"tool_name": "edit_file", "tool_info": {"parameters": {"Path": "/x/app.py"}}},
            tool_name="edit_file",
            args={"Path": "/x/app.py"},
            tool_id="ed1",
            is_done=True,
        )
        self.assertEqual(tracker2.recent_tools, ["✓ ✏️ Editing `app.py`"])

        next_steps = [
            {"title": "Edit code", "status": "done"},
            {"title": "Run tests", "status": "in_progress"},
        ]
        next_status = tracker2.on_tool_event(
            {"tool_name": "update_steps", "tool_info": {"parameters": {"steps": next_steps}}},
            tool_name="update_steps",
            args={"steps": next_steps},
            tool_id="us2",
            is_done=True,
        )
        self.assertEqual(tracker2.recent_tools, ["✓ ✏️ Editing `app.py`"])
        self.assertEqual(
            next_status,
            "📋 **Steps (1/2)**\n✅ Edit code\n🔄 **Run tests**\n\n✓ ✏️ Editing `app.py`",
        )

    async def test_get_agy_version_and_update_agy(self) -> None:
        from unittest import mock

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            mode_file = root / "upd_mode.txt"
            fake_agy = root / "fake-agy"

            def _make_script(ver: str) -> str:
                return f"""#!/usr/bin/env python3
import os, sys
from pathlib import Path

args = sys.argv[1:]
mode_file = Path({str(mode_file)!r})
target = Path({str(fake_agy)!r})

if args == ["--version"]:
    if mode_file.exists() and mode_file.read_text(encoding="utf-8").strip() == "bad_ver":
        sys.exit(2)
    print({ver!r})
    sys.exit(0)

if args == ["update"]:
    assert "AGY_CLI_DISABLE_AUTO_UPDATE" not in os.environ
    mode = mode_file.read_text(encoding="utf-8").strip() if mode_file.exists() else "noop"
    if mode == "noop":
        print("✓ You are already on the latest version.")
        sys.exit(0)
    if mode == "fail":
        print("network down", file=sys.stderr)
        sys.exit(1)
    if mode == "upgrade":
        tmp = target.with_suffix(".new")
        tmp.write_text(target.read_text(encoding="utf-8").replace({ver!r}, "1.5.31"), encoding="utf-8")
        tmp.chmod(0o755)
        tmp.replace(target)
        print("✓ Updated to 1.5.31")
        sys.exit(0)
sys.exit(1)
"""

            fake_agy.write_text(_make_script("1.5.30"), encoding="utf-8")
            fake_agy.chmod(0o755)
            runner = AgyRunner(agy_bin=str(fake_agy))

            # 1. Version check + failed version check
            self.assertEqual(await runner.get_agy_version(), "1.5.30")
            mode_file.write_text("bad_ver", encoding="utf-8")
            self.assertIsNone(await runner.get_agy_version())

            # 2. Update noop (already latest) with AGY_CLI_DISABLE_AUTO_UPDATE cleared in child env
            mode_file.write_text("noop", encoding="utf-8")
            saved_disable = os.environ.get("AGY_CLI_DISABLE_AUTO_UPDATE")
            os.environ["AGY_CLI_DISABLE_AUTO_UPDATE"] = "true"
            try:
                fake_acp = mock.AsyncMock()
                runner._acp = fake_acp
                res_noop = await runner.update_agy(reason="periodic", recycle_acp=True)
                self.assertTrue(res_noop.ok)
                self.assertFalse(res_noop.updated)
                self.assertEqual(res_noop.before_version, "1.5.30")
                self.assertEqual(res_noop.after_version, "1.5.30")
                fake_acp.recycle_if_stale.assert_awaited_once()

                # 3. Real binary upgrade swaps file atomically and reports 1.5.30 -> 1.5.31
                mode_file.write_text("upgrade", encoding="utf-8")
                fake_acp.recycle_if_stale.reset_mock()
                res_up = await runner.update_agy(reason="manual", recycle_acp=True)
                self.assertTrue(res_up.ok)
                self.assertTrue(res_up.updated)
                self.assertEqual(res_up.before_version, "1.5.30")
                self.assertEqual(res_up.after_version, "1.5.31")
                fake_acp.recycle_if_stale.assert_awaited_once()

                # 4. Failed update returns ok=False and error message
                mode_file.write_text("fail", encoding="utf-8")
                res_fail = await runner.update_agy(reason="manual", recycle_acp=False)
                self.assertFalse(res_fail.ok)
                self.assertFalse(res_fail.updated)
                self.assertIn("network down", res_fail.error or "")

                # 5. update_agy records last_update_at / last_update_result and get_cached_agy_version
                # caches by binary fingerprint until the binary changes on disk.
                mode_file.write_text("noop", encoding="utf-8")
                runner2 = AgyRunner(agy_bin=str(fake_agy), use_acp=False)
                self.assertFalse(runner2.get_acp_status().enabled)
                res_rec = await runner2.update_agy(reason="telemetry", recycle_acp=False)
                self.assertIsNotNone(runner2.last_update_at)
                self.assertIs(runner2.last_update_result, res_rec)
                with mock.patch.object(
                    runner2,
                    "get_agy_version",
                    wraps=runner2.get_agy_version,
                ) as ver_spy:
                    v1 = await runner2.get_cached_agy_version()
                    v2 = await runner2.get_cached_agy_version()
                    self.assertEqual(v1, "1.5.31")
                    self.assertEqual(v2, "1.5.31")
                    self.assertEqual(ver_spy.await_count, 0)

                    tmp_b = root / "fake-agy.v2"
                    tmp_b.write_text(_make_script("1.5.32"), encoding="utf-8")
                    tmp_b.chmod(0o755)
                    tmp_b.replace(fake_agy)
                    v3 = await runner2.get_cached_agy_version()
                    self.assertEqual(v3, "1.5.32")
                    self.assertEqual(ver_spy.await_count, 1)
            finally:
                if saved_disable is None:
                    os.environ.pop("AGY_CLI_DISABLE_AUTO_UPDATE", None)
                else:
                    os.environ["AGY_CLI_DISABLE_AUTO_UPDATE"] = saved_disable

    async def test_cli_run_turn_computes_cost_and_traces_breakdown(self) -> None:
        from unittest import mock
        from agy_bridge.core.trace import TraceLogger

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            ws = root / "ws"
            ws.mkdir()
            fake_cli = root / "fake-cli"
            fake_cli.write_text(
                """#!/usr/bin/env python3
import json
print(json.dumps({"event": "init", "conversation_id": "conv-cost", "model": "gemini-4-hydrogen-medium"}))
print(json.dumps({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "hi"}}))
print(json.dumps({"event": "result", "result": {"status": "SUCCESS", "duration_seconds": 2.0, "usage": {
    "input_tokens": 3000,
    "cache_read_tokens": 10000,
    "output_tokens": 400,
    "thinking_tokens": 150,
    "total_tokens": 3400,
}}}))
""",
                encoding="utf-8",
            )
            fake_cli.chmod(0o755)
            trace_path = root / "cli_trace.jsonl"
            trace = TraceLogger(trace_path)
            runner = AgyRunner(agy_bin=str(fake_cli), use_acp=False, trace=trace)
            with mock.patch.dict(os.environ, {"AGY_MODEL_PRICING_PATH": str(root / "missing.json")}):
                res = await runner.run_turn(prompt="cost", workspace_dir=ws, thread_id=5)

            self.assertEqual(res.status, "SUCCESS")
            self.assertEqual(res.model, "gemini-4-hydrogen-medium")
            self.assertEqual(res.total_tokens, 3400)
            self.assertEqual(
                res.token_usage,
                {"input": 3000, "cache_read": 10000, "output": 400, "thinking": 150, "total": 3400},
            )
            assert res.cost_usd is not None
            self.assertFalse(res.cost_usd["estimated"])
            expected_usd = (3000 * 1.5 + 10000 * 0.075 + 400 * 7.5) / 1e6
            self.assertAlmostEqual(res.cost_usd["total_usd"], expected_usd, places=6)

            evs = [json.loads(l) for l in trace_path.read_text(encoding="utf-8").splitlines() if l.strip()]
            done_evs = [e for e in evs if e.get("event") == "cli_result"]
            self.assertEqual(len(done_evs), 1)
            self.assertEqual(done_evs[0]["model"], "gemini-4-hydrogen-medium")
            self.assertAlmostEqual(done_evs[0]["cost_usd"], expected_usd, places=6)
            self.assertEqual(done_evs[0]["cost_breakdown"]["thinking_usd"], round(150 * 7.5 / 1e6, 6))

    def test_transcript_per_model_costing_and_fallbacks(self) -> None:
        from agy_bridge.agy.pricing import (
            compute_turn_cost_from_models,
            read_transcript_model_usage,
            resolve_transcript_model,
            snapshot_transcript_offset,
        )

        neon_spec = {
            "model": "gemini-pro-orchestrator-neon",
            "orchestrator": {
                "planner": "Gemini 4 Neon (Medium)",
                "executor": "Gemini 4 Hydrogen (Medium)",
            },
        }
        opus_spec = {
            "model": "gemini-pro-orchestrator-neon",
            "orchestrator": {
                "planner": "Claude Opus 5.5 (High)",
                "executor": "Claude Sonnet 5.5 (Medium)",
            },
        }
        self.assertEqual(resolve_transcript_model("gemini-pro-orchestrator-neon", neon_spec), "Gemini 4 Neon (Medium)")
        self.assertEqual(resolve_transcript_model("gemini-flash-worker-agy", neon_spec), "Gemini 4 Hydrogen (Medium)")
        self.assertEqual(resolve_transcript_model("gemini-pro-orchestrator-neon", None), "gemini-4-neon")
        self.assertEqual(resolve_transcript_model("gemini-flash-worker-agy", None), "gemini-4-hydrogen")
        self.assertEqual(resolve_transcript_model("claude-opus-5-5-high", opus_spec), "claude-opus-5-5-high")
        self.assertEqual(resolve_transcript_model(None, neon_spec, fallback_model="gemini-helium-low"), "gemini-helium-low")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            brain = root / "brain"
            missing_cache = root / "missing.json"

            # Missing transcript returns None and offset 0
            self.assertEqual(snapshot_transcript_offset(brain, "conv-none"), 0)
            self.assertIsNone(read_transcript_model_usage(brain, "conv-none", cache_path=missing_cache))

            # Plan-only Orchestrator turn (100% Neon, no worker) + CHECKPOINT model=None inheritance
            cid_plan = "conv-plan-only"
            tp_plan = brain / cid_plan / ".system_generated" / "logs" / "transcript.jsonl"
            tp_plan.parent.mkdir(parents=True)
            tp_plan.write_text(
                json.dumps({"type": "PLANNER_RESPONSE", "model": "gemini-pro-orchestrator-neon", "input_tokens": 1000, "cache_read_tokens": 0, "output_tokens": 100}) + "\n",
                encoding="utf-8",
            )
            off = snapshot_transcript_offset(brain, cid_plan)
            with tp_plan.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"type": "PLANNER_RESPONSE", "model": "gemini-pro-orchestrator-neon", "input_tokens": 10000, "cache_read_tokens": 20000, "output_tokens": 2000}) + "\n")
                fh.write(json.dumps({"type": "CHECKPOINT", "model": None, "input_tokens": 5000, "cache_read_tokens": 10000, "output_tokens": 1000}) + "\n")
            pm_plan = read_transcript_model_usage(brain, cid_plan, start_offset=off, model_spec=neon_spec, cache_path=missing_cache)
            assert pm_plan is not None
            self.assertEqual(len(pm_plan), 1)
            self.assertEqual(pm_plan[0]["model"], "gemini-4-neon")
            self.assertEqual(pm_plan[0]["steps"], 2)
            self.assertEqual(pm_plan[0]["input"], 15000)
            self.assertEqual(pm_plan[0]["cache_read"], 30000)
            self.assertEqual(pm_plan[0]["output"], 3000)
            c_plan = compute_turn_cost_from_models(pm_plan, turn_thinking_tokens=1000, cache_path=missing_cache)
            assert c_plan is not None
            self.assertFalse(c_plan["estimated"])
            self.assertEqual(c_plan["source"], "transcript")
            self.assertEqual(c_plan["pricing_model"], "gemini-4-neon")
            exp_plan = (15000 * 3.0 + 30000 * 0.15 + 3000 * 15.0) / 1e6
            self.assertAlmostEqual(c_plan["total_usd"], exp_plan, places=6)
            self.assertAlmostEqual(c_plan["thinking_usd"], 1000 * 15.0 / 1e6, places=6)

            # Plan + execute Neon + Hydrogen turn
            cid_mix = "conv-mix"
            tp_mix = brain / cid_mix / ".system_generated" / "logs" / "transcript.jsonl"
            tp_mix.parent.mkdir(parents=True)
            tp_mix.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "PLANNER_RESPONSE", "model": "gemini-pro-orchestrator-neon", "input_tokens": 10000, "cache_read_tokens": 100000, "output_tokens": 2000}),
                        json.dumps({"type": "PLANNER_RESPONSE", "model": "gemini-flash-worker-agy", "input_tokens": 40000, "cache_read_tokens": 200000, "output_tokens": 8000}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            pm_mix = read_transcript_model_usage(brain, cid_mix, model_spec=neon_spec, cache_path=missing_cache)
            assert pm_mix is not None
            c_mix = compute_turn_cost_from_models(pm_mix, turn_thinking_tokens=5000, cache_path=missing_cache)
            assert c_mix is not None
            self.assertFalse(c_mix["estimated"])
            self.assertEqual(c_mix["pricing_model"], "gemini-4-neon+gemini-4-hydrogen")
            neon_usd = (10000 * 3.0 + 100000 * 0.15 + 2000 * 15.0) / 1e6
            hyd_usd = (40000 * 1.5 + 200000 * 0.075 + 8000 * 7.5) / 1e6
            self.assertAlmostEqual(c_mix["total_usd"], neon_usd + hyd_usd, places=6)
            # Proportional thinking allocation: 1000 to neon, 4000 to hydrogen
            self.assertAlmostEqual(c_mix["thinking_usd"], (1000 * 15.0 + 4000 * 7.5) / 1e6, places=6)

            # Opus + Sonnet transcript
            cid_opus = "conv-opus"
            tp_opus = brain / cid_opus / ".system_generated" / "logs" / "transcript.jsonl"
            tp_opus.parent.mkdir(parents=True)
            tp_opus.write_text(
                "\n".join(
                    [
                        json.dumps({"type": "PLANNER_RESPONSE", "model": "claude-opus-5-5-high", "input_tokens": 10000, "cache_read_tokens": 0, "output_tokens": 1000}),
                        json.dumps({"type": "PLANNER_RESPONSE", "model": "claude-sonnet-5-5-medium", "input_tokens": 20000, "cache_read_tokens": 0, "output_tokens": 2000}),
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            pm_opus = read_transcript_model_usage(brain, cid_opus, model_spec=opus_spec, cache_path=missing_cache)
            assert pm_opus is not None
            c_opus = compute_turn_cost_from_models(pm_opus, cache_path=missing_cache)
            assert c_opus is not None
            self.assertEqual(c_opus["pricing_model"], "claude-opus-5-5+claude-sonnet-5-5")
            exp_opus = (10000 * 4.0 + 1000 * 20.0 + 20000 * 2.0 + 2000 * 10.0) / 1e6
            self.assertAlmostEqual(c_opus["total_usd"], exp_opus, places=6)

            # Unknown model pricing returns None so caller falls back
            self.assertIsNone(
                compute_turn_cost_from_models(
                    [{"model": "mystery-model-99", "steps": 1, "input": 100, "cache_read": 0, "output": 10, "total": 110}],
                    cache_path=missing_cache,
                )
            )


async def _async_append(lst: list[str], val: str) -> None:
    lst.append(val)


if __name__ == "__main__":
    unittest.main()
