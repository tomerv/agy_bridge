"""Unit tests for tools/trace_timeline.py (CLI and ACP stream timelines)."""

from __future__ import annotations

import json
import re
import sys
import tempfile
import unittest
from pathlib import Path

BRIDGE_DIR = Path(__file__).resolve().parent.parent
TOOLS_DIR = BRIDGE_DIR / "tools"
for p in (str(BRIDGE_DIR), str(TOOLS_DIR)):
    if p not in sys.path:
        sys.path.insert(0, p)

import trace_timeline  # noqa: E402
from agy_bridge.core.trace import preview_text  # noqa: E402


def _extract_embedded_json(html_text: str) -> tuple[list[dict], dict]:
    ev_match = re.search(r"const RAW_EVENTS = (\[.*?\]);\n", html_text)
    meta_match = re.search(r"const META = (\{.*?\});\n", html_text)
    assert ev_match is not None, "RAW_EVENTS not found in HTML"
    assert meta_match is not None, "META not found in HTML"
    return json.loads(ev_match.group(1)), json.loads(meta_match.group(1))


class TraceTimelineTest(unittest.TestCase):
    def test_cli_turn_enrichment_and_status_reconstruction(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            trace_path = root / "trace.jsonl"
            brain_dir = root / "brain"
            out_path = root / "out" / "cli-timeline.html"
            sid = "11111111-2222-3333-4444-555555555555"
            logs_dir = brain_dir / sid / ".system_generated" / "logs"
            logs_dir.mkdir(parents=True)

            user_prompt = "Build a tiny demo page and summarize what you created in detail so status exceeds preview."
            plan_text = "1. Inspect files\n2. Write HTML\n3. Reply"
            thought_1 = "Let me inspect the workspace directory first."
            thought_2 = "Everything looks clear; submitting the plan."
            resp_part1 = "Created `demo.html` successfully with interactive controls. "
            resp_part2 = "Verified layout cleanly with no missing packages."
            full_response = resp_part1 + resp_part2

            transcript_entries = [
                {
                    "type": "USER_INPUT",
                    "created_at": "2026-11-28T16:22:22Z",
                    "content": f"<USER_REQUEST>\n{user_prompt}\n</USER_REQUEST>",
                },
                {
                    "type": "PLANNER_RESPONSE",
                    "created_at": "2026-11-28T16:22:24Z",
                    "thinking": thought_1,
                    "tool_calls": [
                        {
                            "name": "run_command",
                            "args": {
                                "CommandLine": "ls -la /tmp/demo",
                                "toolSummary": "Inspect workspace files for demo",
                            },
                        }
                    ],
                },
                {
                    "type": "PLANNER_RESPONSE",
                    "created_at": "2026-11-28T16:22:26Z",
                    "thinking": thought_2,
                    "tool_calls": [
                        {
                            "name": "exit_plan_mode",
                            "args": {"plan": plan_text},
                        }
                    ],
                },
                {
                    "type": "SYSTEM_MESSAGE",
                    "created_at": "2026-11-28T16:22:28Z",
                    "content": "Plan mode is off. Execute step by step.",
                },
                {
                    "type": "PLANNER_RESPONSE",
                    "created_at": "2026-11-28T16:22:30Z",
                    "content": full_response,
                },
            ]
            (logs_dir / "transcript_full.jsonl").write_text(
                "\n".join(json.dumps(e) for e in transcript_entries) + "\n",
                encoding="utf-8",
            )

            # Build realistic long status messages (>100 chars so preview differs from full_text)
            st_init = "⏳ 🧠 Thinking..."
            st_tool1 = "⏳ ⚙️ Inspect workspace files for demo"
            st_tool1_done = "⏳ ✓ ⚙️ Inspect workspace files for demo\n→ 🧠 Analyzing results..."
            st_plan_prep = "⏳ 📋 Preparing plan..."
            st_plan_ready = "⏳ 📋 Plan ready — starting execution..."
            # Re-verify long line (>100 chars): repeat or verify exact length > 100
            st_tool2 = (
                "⏳ ✓ ⚙️ Inspect workspace files for demo\n"
                "✓ ✏️ Writing a rather long file name description for testing full status match"
            )
            st_writing = f"{st_tool1_done.splitlines()[0]}\n→ ✍️ Writing response..."
            # Actually only the tools tracked by tracker appear; here run_command + exit_plan_mode cleared recent_tools!
            # After exit_plan_mode, on_text_delta produces: "⏳ ✍️ Writing response..."
            st_writing_after_plan = "⏳ ✍️ Writing response..."
            # Use long second run_command or check st_tool1_done (>100? len(st_tool1_done)=64, let's make toolSummary longer!)
            del st_tool2, st_writing
            long_summary = (
                "Inspect workspace directory and all configuration files thoroughly before planning"
            )
            transcript_entries[1]["tool_calls"][0]["args"]["toolSummary"] = long_summary
            (logs_dir / "transcript_full.jsonl").write_text(
                "\n".join(json.dumps(e) for e in transcript_entries) + "\n",
                encoding="utf-8",
            )
            st_tool1 = f"⏳ ⚙️ {long_summary}"
            st_tool1_done = f"⏳ ✓ ⚙️ {long_summary}\n→ 🧠 Analyzing results..."
            assert len(st_tool1_done) > 100

            trace_events = [
                {
                    "ts": "2026-11-28T18:22:22.100+02:00",
                    "mono": 100.0,
                    "src": "bridge",
                    "event": "user_message_received",
                    "tid": 797,
                    "msg_id": 801,
                    "chars": len(user_prompt),
                    "preview": preview_text(user_prompt, 100),
                },
                {
                    "ts": "2026-11-28T18:22:22.200+02:00",
                    "mono": 100.1,
                    "src": "cli",
                    "event": "cli_start",
                    "tid": 797,
                    "prompt_len": len(user_prompt),
                },
                {
                    "ts": "2026-11-28T18:22:23.000+02:00",
                    "mono": 100.9,
                    "src": "cli",
                    "event": "cli_init",
                    "tid": 797,
                    "sid": sid,
                },
                {
                    "ts": "2026-11-28T18:22:23.050+02:00",
                    "mono": 100.95,
                    "src": "status",
                    "event": "status_progress",
                    "tid": 797,
                    "action": "queued",
                    "preview": preview_text(st_init, 100),
                },
                {
                    "ts": "2026-11-28T18:22:23.100+02:00",
                    "mono": 101.0,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "user_input",
                    "state": "DONE",
                },
                {
                    "ts": "2026-11-28T18:22:23.150+02:00",
                    "mono": 101.05,
                    "src": "status",
                    "event": "status_sent",
                    "tid": 797,
                    "msg_id": 802,
                    "chars": len(trace_timeline._render_status_html(st_init)),
                    "preview": preview_text(st_init, 100),
                },
                {
                    "ts": "2026-11-28T18:22:24.000+02:00",
                    "mono": 101.9,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "agent_response",
                    "state": "DONE",
                },
                {
                    "ts": "2026-11-28T18:22:24.100+02:00",
                    "mono": 102.0,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "tool",
                    "tool": "run_command",
                    "state": "ACTIVE",
                },
                {
                    "ts": "2026-11-28T18:22:24.110+02:00",
                    "mono": 102.01,
                    "src": "status",
                    "event": "status_progress",
                    "tid": 797,
                    "msg_id": 802,
                    "action": "queued",
                    "preview": preview_text(st_tool1, 100),
                },
                {
                    "ts": "2026-11-28T18:22:25.100+02:00",
                    "mono": 103.0,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "tool",
                    "tool": "run_command",
                    "state": "DONE",
                },
                {
                    "ts": "2026-11-28T18:22:25.110+02:00",
                    "mono": 103.01,
                    "src": "status",
                    "event": "status_progress",
                    "tid": 797,
                    "msg_id": 802,
                    "action": "queued",
                    "preview": preview_text(st_tool1_done, 100),
                },
                {
                    "ts": "2026-11-28T18:22:25.300+02:00",
                    "mono": 103.2,
                    "src": "status",
                    "event": "status_edited",
                    "tid": 797,
                    "msg_id": 802,
                    "ok": True,
                    "chars": len(trace_timeline._render_status_html(st_tool1_done)),
                    "preview": preview_text(st_tool1_done, 100),
                },
                {
                    "ts": "2026-11-28T18:22:26.500+02:00",
                    "mono": 104.4,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "agent_response",
                    "state": "DONE",
                },
                {
                    "ts": "2026-11-28T18:22:26.600+02:00",
                    "mono": 104.5,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "tool",
                    "tool": "exit_plan_mode",
                    "state": "ACTIVE",
                },
                {
                    "ts": "2026-11-28T18:22:26.610+02:00",
                    "mono": 104.51,
                    "src": "status",
                    "event": "status_progress",
                    "tid": 797,
                    "msg_id": 802,
                    "action": "queued",
                    "preview": preview_text(st_plan_prep, 100),
                },
                {
                    "ts": "2026-11-28T18:22:27.000+02:00",
                    "mono": 104.9,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "tool",
                    "tool": "exit_plan_mode",
                    "state": "DONE",
                },
                {
                    "ts": "2026-11-28T18:22:27.010+02:00",
                    "mono": 104.91,
                    "src": "status",
                    "event": "status_progress",
                    "tid": 797,
                    "msg_id": 802,
                    "action": "queued",
                    "preview": preview_text(st_plan_ready, 100),
                },
                {
                    "ts": "2026-11-28T18:22:27.100+02:00",
                    "mono": 105.0,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "system_message",
                    "state": "DONE",
                },
                {
                    "ts": "2026-11-28T18:22:27.200+02:00",
                    "mono": 105.1,
                    "src": "status",
                    "event": "status_edited",
                    "tid": 797,
                    "msg_id": 802,
                    "ok": True,
                    "chars": len(trace_timeline._render_status_html(st_plan_ready)),
                    "preview": preview_text(st_plan_ready, 100),
                },
                {
                    "ts": "2026-11-28T18:22:30.000+02:00",
                    "mono": 107.9,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "agent_response",
                    "state": "ACTIVE",
                    "chars": len(resp_part1),
                },
                {
                    "ts": "2026-11-28T18:22:30.010+02:00",
                    "mono": 107.91,
                    "src": "status",
                    "event": "status_progress",
                    "tid": 797,
                    "msg_id": 802,
                    "action": "queued",
                    "preview": preview_text(st_writing_after_plan, 100),
                },
                {
                    "ts": "2026-11-28T18:22:30.200+02:00",
                    "mono": 108.1,
                    "src": "status",
                    "event": "status_edited",
                    "tid": 797,
                    "msg_id": 802,
                    "ok": True,
                    "chars": len(trace_timeline._render_status_html(st_writing_after_plan)),
                    "preview": preview_text(st_writing_after_plan, 100),
                },
                {
                    "ts": "2026-11-28T18:22:30.400+02:00",
                    "mono": 108.3,
                    "src": "cli",
                    "event": "cli_step_update",
                    "tid": 797,
                    "sid": sid,
                    "step_type": "agent_response",
                    "state": "DONE",
                    "chars": len(resp_part2) + 1,  # Test 1-char tolerance on trailing DONE delta
                },
                {
                    "ts": "2026-11-28T18:22:30.800+02:00",
                    "mono": 108.7,
                    "src": "cli",
                    "event": "cli_result",
                    "tid": 797,
                    "sid": sid,
                    "status": "SUCCESS",
                    "duration_seconds": 8.6,
                    "total_tokens": 12345,
                    "final_len": len(full_response),
                },
                {
                    "ts": "2026-11-28T18:22:30.850+02:00",
                    "mono": 108.75,
                    "src": "bridge",
                    "event": "turn_end",
                    "tid": 797,
                    "sid": sid,
                    "status": "SUCCESS",
                },
                {
                    "ts": "2026-11-28T18:22:31.000+02:00",
                    "mono": 108.9,
                    "src": "bridge",
                    "event": "final_send",
                    "tid": 797,
                    "msg_id": 805,
                    "replaced_status_id": 802,
                    "chars": len(trace_timeline.markdown_to_telegram_html(full_response)),
                    "preview": preview_text(full_response, 100),
                },
                {
                    "ts": "2026-11-28T18:22:31.100+02:00",
                    "mono": 109.0,
                    "src": "status",
                    "event": "status_retired",
                    "msg_id": 802,
                    "action": "deleted",
                },
            ]
            trace_path.write_text(
                "\n".join(json.dumps(e) for e in trace_events) + "\n",
                encoding="utf-8",
            )

            rc = trace_timeline.main(
                [
                    "--trace",
                    str(trace_path),
                    "--brain-dir",
                    str(brain_dir),
                    "--topic",
                    "797",
                    "--latest",
                    "--out",
                    str(out_path),
                ]
            )
            self.assertEqual(rc, 0)
            html = out_path.read_text(encoding="utf-8")
            self.assertIn("agy CLI Stream & Telegram Message Trace Timeline", html)
            self.assertIn('id="prevEventBtn"', html)
            self.assertIn('id="nextEventBtn"', html)
            self.assertIn('id="navCounter"', html)
            self.assertIn("function jumpRelativeEvent", html)

            events, meta = _extract_embedded_json(html)
            self.assertTrue(meta["transcript_used"])

            tools = [
                e for e in events if e.get("event") == "cli_step_update" and e.get("step_type") == "tool"
            ]
            self.assertEqual(
                [(t["tool"], t.get("cli_tool_phase"), t.get("tool_id")) for t in tools],
                [
                    ("run_command", "start", "cli-tool-1"),
                    ("run_command", "end", "cli-tool-1"),
                    ("exit_plan_mode", "start", "cli-tool-2"),
                    ("exit_plan_mode", "end", "cli-tool-2"),
                ],
            )
            self.assertIn("ls -la /tmp/demo", tools[0]["full_text"])
            self.assertEqual(
                tools[0]["tool_detail"],
                trace_timeline._short_tool_detail("run_command", {"toolSummary": long_summary}),
            )
            self.assertTrue(len(tools[0]["tool_detail"]) <= 42)
            self.assertIn(plan_text, tools[2]["full_text"])

            # Verify thinking on planner turns, system_message, user_input, and streamed deltas
            thoughts = [
                e
                for e in events
                if e.get("event") == "cli_step_update" and e.get("thought_chars")
            ]
            self.assertEqual([t["full_text"] for t in thoughts], [thought_1, thought_2])

            sys_ev = next(
                e
                for e in events
                if e.get("event") == "cli_step_update" and e.get("step_type") == "system_message"
            )
            self.assertEqual(sys_ev["full_text"], "Plan mode is off. Execute step by step.")

            deltas = [
                e
                for e in events
                if e.get("event") == "cli_step_update"
                and e.get("step_type") == "agent_response"
                and (e.get("chars") or 0) > 0
            ]
            self.assertEqual([(d["chunk_idx"], d["full_text"]) for d in deltas], [(1, resp_part1), (2, resp_part2)])

            # Verify Telegram status_edited reconstruction restored full untruncated string
            edited = [e for e in events if e.get("event") == "status_edited"]
            self.assertEqual(edited[0]["full_text"], st_tool1_done)
            self.assertEqual(edited[1]["full_text"], st_plan_ready)
            self.assertEqual(edited[2]["full_text"], st_writing_after_plan)

            final_ev = next(e for e in events if e.get("event") == "final_send")
            self.assertEqual(final_ev["full_text"], full_response)

    def test_acp_turn_regression(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            trace_path = root / "trace.jsonl"
            brain_dir = root / "brain"
            out_path = root / "acp-timeline.html"
            sid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
            logs_dir = brain_dir / sid / ".system_generated" / "logs"
            logs_dir.mkdir(parents=True)

            user_prompt = "Check app status"
            thought_txt = "Inspecting app status quickly."
            tool_summary = (
                "Check status across services and configuration files so the preview is longer than 100 characters"
            )
            resp_txt = "All services are running smoothly."

            transcript_entries = [
                {
                    "type": "USER_INPUT",
                    "created_at": "2026-11-28T16:10:00Z",
                    "content": f"<USER_REQUEST>\n{user_prompt}\n</USER_REQUEST>",
                },
                {
                    "type": "PLANNER_RESPONSE",
                    "created_at": "2026-11-28T16:10:01Z",
                    "thinking": thought_txt,
                    "tool_calls": [
                        {
                            "name": "run_command",
                            "args": {"CommandLine": "systemctl status demo", "toolSummary": tool_summary},
                        }
                    ],
                },
                {
                    "type": "PLANNER_RESPONSE",
                    "created_at": "2026-11-28T16:10:04Z",
                    "content": resp_txt,
                },
            ]
            (logs_dir / "transcript_full.jsonl").write_text(
                "\n".join(json.dumps(e) for e in transcript_entries) + "\n",
                encoding="utf-8",
            )

            st_init = "⏳ 🧠 Thinking..."
            st_tool_done = f"⏳ ✓ ⚙️ {tool_summary}\n→ 🧠 Analyzing results..."
            trace_events = [
                {
                    "ts": "2026-11-28T18:10:00.000+02:00",
                    "mono": 200.0,
                    "src": "bridge",
                    "event": "user_message_received",
                    "tid": 123,
                    "msg_id": 500,
                    "chars": len(user_prompt),
                    "preview": preview_text(user_prompt, 100),
                },
                {
                    "ts": "2026-11-28T18:10:00.100+02:00",
                    "mono": 200.1,
                    "src": "acp",
                    "event": "acp_start_begin",
                    "tid": 123,
                },
                {
                    "ts": "2026-11-28T18:10:00.400+02:00",
                    "mono": 200.4,
                    "src": "acp",
                    "event": "acp_start_ready",
                    "tid": 123,
                },
                {
                    "ts": "2026-11-28T18:10:00.500+02:00",
                    "mono": 200.5,
                    "src": "acp",
                    "event": "session_setup_begin",
                    "tid": 123,
                    "cold_start": False,
                },
                {
                    "ts": "2026-11-28T18:10:00.700+02:00",
                    "mono": 200.7,
                    "src": "acp",
                    "event": "session_setup_ready",
                    "tid": 123,
                    "sid": sid,
                },
                {
                    "ts": "2026-11-28T18:10:00.800+02:00",
                    "mono": 200.8,
                    "src": "acp",
                    "event": "prompt_dispatch",
                    "tid": 123,
                    "sid": sid,
                    "prompt_len": len(user_prompt),
                    "thinking_status": "🧠 Thinking...",
                },
                {
                    "ts": "2026-11-28T18:10:00.850+02:00",
                    "mono": 200.85,
                    "src": "status",
                    "event": "status_sent",
                    "tid": 123,
                    "msg_id": 501,
                    "chars": len(trace_timeline._render_status_html(st_init)),
                    "preview": preview_text(st_init, 100),
                },
                {
                    "ts": "2026-11-28T18:10:01.000+02:00",
                    "mono": 201.0,
                    "src": "acp",
                    "event": "stream_update",
                    "tid": 123,
                    "sid": sid,
                    "update_kind": "agent_thought_chunk",
                    "chars": len(thought_txt),
                    "preview": preview_text(thought_txt, 80),
                },
                {
                    "ts": "2026-11-28T18:10:01.200+02:00",
                    "mono": 201.2,
                    "src": "acp",
                    "event": "stream_update",
                    "tid": 123,
                    "sid": sid,
                    "update_kind": "tool_call",
                    "tool_id": "tc-1",
                    "tool": "run_command",
                    "status": "in_progress",
                },
                {
                    "ts": "2026-11-28T18:10:02.200+02:00",
                    "mono": 202.2,
                    "src": "acp",
                    "event": "stream_update",
                    "tid": 123,
                    "sid": sid,
                    "update_kind": "tool_call_update",
                    "tool_id": "tc-1",
                    "tool": "run_command",
                    "status": "completed",
                },
                {
                    "ts": "2026-11-28T18:10:02.250+02:00",
                    "mono": 202.25,
                    "src": "status",
                    "event": "status_progress",
                    "tid": 123,
                    "msg_id": 501,
                    "action": "queued",
                    "preview": preview_text(st_tool_done, 100),
                },
                {
                    "ts": "2026-11-28T18:10:02.400+02:00",
                    "mono": 202.4,
                    "src": "status",
                    "event": "status_edited",
                    "tid": 123,
                    "msg_id": 501,
                    "ok": True,
                    "chars": len(trace_timeline._render_status_html(st_tool_done)),
                    "preview": preview_text(st_tool_done, 100),
                },
                {
                    "ts": "2026-11-28T18:10:03.000+02:00",
                    "mono": 203.0,
                    "src": "acp",
                    "event": "stream_update",
                    "tid": 123,
                    "sid": sid,
                    "update_kind": "agent_message_chunk",
                    "chunk_idx": 1,
                    "chars": len(resp_txt),
                    "preview": preview_text(resp_txt, 100),
                },
                {
                    "ts": "2026-11-28T18:10:03.200+02:00",
                    "mono": 203.2,
                    "src": "acp",
                    "event": "prompt_done",
                    "tid": 123,
                    "sid": sid,
                    "stop_reason": "end_turn",
                    "status": "SUCCESS",
                    "final_len": len(resp_txt),
                    "total_tokens": 500,
                },
                {
                    "ts": "2026-11-28T18:10:03.250+02:00",
                    "mono": 203.25,
                    "src": "bridge",
                    "event": "turn_end",
                    "tid": 123,
                    "sid": sid,
                    "status": "SUCCESS",
                },
                {
                    "ts": "2026-11-28T18:10:03.400+02:00",
                    "mono": 203.4,
                    "src": "bridge",
                    "event": "final_send",
                    "tid": 123,
                    "msg_id": 502,
                    "replaced_status_id": 501,
                    "chars": len(trace_timeline.markdown_to_telegram_html(resp_txt)),
                    "preview": preview_text(resp_txt, 100),
                },
            ]
            trace_path.write_text(
                "\n".join(json.dumps(e) for e in trace_events) + "\n",
                encoding="utf-8",
            )

            rc = trace_timeline.main(
                [
                    "--trace",
                    str(trace_path),
                    "--brain-dir",
                    str(brain_dir),
                    "--out",
                    str(out_path),
                ]
            )
            self.assertEqual(rc, 0)
            html = out_path.read_text(encoding="utf-8")
            self.assertIn("agy ACP Stream & Telegram Message Trace Timeline", html)

            events, meta = _extract_embedded_json(html)
            self.assertTrue(meta["transcript_used"])
            th = next(e for e in events if e.get("update_kind") == "agent_thought_chunk")
            self.assertEqual(th["full_text"], thought_txt)
            tc = next(e for e in events if e.get("update_kind") == "tool_call")
            self.assertIn("systemctl status demo", tc["full_text"])
            self.assertEqual(
                tc["tool_detail"],
                trace_timeline._short_tool_detail("run_command", {"toolSummary": tool_summary}),
            )
            ed = next(e for e in events if e.get("event") == "status_edited")
            self.assertEqual(ed["full_text"], st_tool_done)
            msg = next(e for e in events if e.get("update_kind") == "agent_message_chunk")
            self.assertEqual(msg["full_text"], resp_txt)


if __name__ == "__main__":
    unittest.main()
