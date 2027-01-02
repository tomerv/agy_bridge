"""Unit and integration tests for `acp_client.AcpClient` and hybrid `AgyRunner` routing."""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

BRIDGE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BRIDGE_DIR))
TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))
from _test_logging import configure_test_logging  # noqa: E402

configure_test_logging()

from agy_bridge.agy.acp import AcpClient, AcpProcessError  # noqa: E402
from agy_bridge.agy.runner import AgyRunner  # noqa: E402
from agy_bridge.core.config import DEFAULT_MODELS_CONFIG  # noqa: E402
from agy_bridge.core.trace import TraceLogger  # noqa: E402

_FAKE_ACP_BIN = """#!/usr/bin/env python3
import json
import os
import sys
import threading
import time
from pathlib import Path

args = sys.argv[1:]
write_lock = threading.Lock()
cancel_events = {}
sessions = {}
seq = [0]

def send(obj):
    with write_lock:
        print(json.dumps(obj), flush=True)

if not args or args[0] != "acp":
    # CLI `-p` fallback mode for hybrid routing test.
    prompt = ""
    conv_id = None
    model_arg = None
    settings_arg = None
    i = 0
    while i < len(args):
        if args[i] == "-p" and i + 1 < len(args):
            prompt = args[i + 1]
            i += 2
        elif args[i] == "--conversation" and i + 1 < len(args):
            conv_id = args[i + 1]
            i += 2
        elif args[i] == "--model" and i + 1 < len(args):
            model_arg = args[i + 1]
            i += 2
        elif args[i] == "--settings" and i + 1 < len(args):
            settings_arg = args[i + 1]
            i += 2
        else:
            i += 1
    cid = conv_id or "conv-cli-1"
    with (Path.cwd() / "cli_calls.jsonl").open("a", encoding="utf-8") as fh:
        fh.write(json.dumps({"prompt": prompt, "conv": conv_id, "model": model_arg, "settings": settings_arg}) + "\\n")
    send({"event": "init", "conversation_id": cid})
    send({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": f"CLI reply: {prompt}"}})
    send({"event": "result", "result": {"status": "SUCCESS"}})
    sys.exit(0)

log_path = Path(os.environ["ACP_TEST_LOG"])

def log_event(rec):
    rec["pid"] = os.getpid()
    with write_lock:
        with log_path.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps(rec) + "\\n")

log_event({
    "event": "startup",
    "has_tg_token": "TELEGRAM_BOT_TOKEN" in os.environ,
    "has_topic_id": "AGY_TOPIC_ID" in os.environ,
    "has_ws_dir": "AGY_WORKSPACE_DIR" in os.environ,
    "sock": os.environ.get("AGY_BRIDGE_SOCK", ""),
})

def handle_prompt(req_id, params):
    sid = params["sessionId"]
    prompt = "".join(p.get("text", "") for p in params.get("prompt", []) if isinstance(p, dict))
    ev = cancel_events.setdefault(sid, threading.Event())
    cwd = sessions[sid]["cwd"]
    model_id = sessions[sid]["model"]
    log_event({"method": "session/prompt", "sessionId": sid, "cwd": cwd, "model": model_id, "prompt": prompt})

    if prompt == "CRASH":
        os._exit(42)

    if prompt.startswith("HOLD:"):
        hold_path = Path(prompt.split(":", 1)[1].strip())
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not hold_path.exists():
            time.sleep(0.02)
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"ACP:{sid}:held"}}
        }})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 42}}})
        return

    if prompt == "INLINE_ERR":
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "⚠ failed to construct executor: unknown model key MODEL_PLACEHOLDER_M537: model not found"}}
        }})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 1}}})
        return

    if prompt.startswith("BARRIER:"):
        bdir = Path(prompt.split(":", 1)[1].strip())
        (bdir / f"{sid}.ready").write_text(model_id or "", encoding="utf-8")
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and len(list(bdir.glob("*.ready"))) < 2:
            time.sleep(0.02)
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"done:{model_id}"}}
        }})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 55}}})
        return

    if prompt == "SLEEP_CANCEL":
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "tool_call", "toolCallId": "tc-sleep", "name": "run_command", "status": "in_progress", "args": {"toolSummary": "Sleeping"}}
        }})
        ev.wait(timeout=10.0)
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "cancelled"}})
        return

    if prompt == "ASK_Q":
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Intro before question."}}
        }})
        qs = [{"question": "Favorite fruit?", "options": ["(Recommended) Apple", "Banana"], "is_multi_select": False}]
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "tool_call", "toolCallId": "aq-1", "name": "ask_question", "status": "in_progress", "args": {"questions": qs}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "tool_call_update", "toolCallId": "aq-1", "name": "ask_question", "status": "pending", "args": {"questions": qs}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "\\nFavorite fruit?\\n- [1] (Recommended) Apple\\n- [2] Banana\\n"}}
        }})
        sessions[sid]["awaiting_aq"] = "aq-1"
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 77}}})
        return

    if sessions[sid].pop("awaiting_aq", None):
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "tool_call_update", "toolCallId": "aq-1", "name": "ask_question", "status": "completed", "args": {}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"Chose {prompt}"}}
        }})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 88}}})
        return

    if prompt == "MIDTURN_WAIT":
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Before tool update."}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "tool_call", "toolCallId": "tc-mt1", "name": "run_command", "status": "in_progress", "args": {"toolSummary": "Working"}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Waiting on background task..."}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "usage_update", "used": 100, "size": 1000}
        }})
        time.sleep(0.3)
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Final summary."}}
        }})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 66}}})
        return

    if prompt == "STREAM_STALL":
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "**לא מותקנים ג"}}
        }})
        time.sleep(0.25)
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "לובלית**"}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "usage_update", "used": 120, "size": 1000}
        }})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 44}}})
        return

    if prompt == "STEP_BOUNDARY":
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Step 1 complete."}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "usage_update", "used": 110, "size": 1000}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Step 2 final."}}
        }})
        send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "usage_update", "used": 130, "size": 1000}
        }})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 55}}})
        return

    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "**Checking workspace**\\nDetails"}}
    }})
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "tool_call", "toolCallId": "tc-1", "name": "read_file", "status": "in_progress", "args": {"Path": "notes.md"}}
    }})
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "tool_call_update", "toolCallId": "tc-1", "name": "read_file", "status": "completed", "args": {"Path": "notes.md"}}
    }})
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": f"ACP:{sid}:{prompt}"}}
    }})
    send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 123}}})

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    method = msg.get("method")
    req_id = msg.get("id")
    params = msg.get("params") or {}

    if method == "initialize":
        log_event({"method": "initialize"})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}, "agentInfo": {"name": "Fake ACP", "version": "1.5.31"}}})
    elif method == "session/new":
        seq[0] += 1
        sid = f"acp-sess-{os.getpid()}-{seq[0]}"
        sessions[sid] = {"cwd": params.get("cwd", ""), "model": "gemini-pro-orchestrator-neon"}
        log_event({"method": "session/new", "sessionId": sid, "cwd": params.get("cwd")})
        send({"jsonrpc": "2.0", "id": req_id, "result": {"sessionId": sid, "models": {"currentModelId": "gemini-pro-orchestrator-neon"}}})
    elif method == "session/resume":
        sid = params.get("sessionId", "")
        log_event({"method": "session/resume", "sessionId": sid})
        if sid == "conv-expired":
            send({"jsonrpc": "2.0", "id": req_id, "error": {"code": -32004, "message": "Session not found"}})
        else:
            sessions[sid] = {"cwd": params.get("cwd", ""), "model": "gemini-pro-orchestrator-neon"}
            send({"jsonrpc": "2.0", "id": req_id, "result": {"sessionId": sid, "models": {"currentModelId": "gemini-pro-orchestrator-neon"}}})
    elif method == "session/set_model":
        sid = params["sessionId"]
        mid = params["modelId"]
        log_event({"method": "session/set_model", "sessionId": sid, "modelId": mid})
        if sid in sessions:
            sessions[sid]["model"] = mid
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
    elif method == "session/close":
        sid = params.get("sessionId")
        sessions.pop(sid, None)
        log_event({"method": "session/close", "sessionId": sid})
        send({"jsonrpc": "2.0", "id": req_id, "result": {}})
    elif method == "session/cancel":
        sid = params.get("sessionId")
        log_event({"method": "session/cancel", "sessionId": sid})
        if sid in cancel_events:
            cancel_events[sid].set()
    elif method == "session/prompt":
        sid = params["sessionId"]
        ev = cancel_events.setdefault(sid, threading.Event())
        ev.clear()
        threading.Thread(target=handle_prompt, args=(req_id, params), daemon=True).start()
"""


class AcpClientTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.fake_bin = self.root / "fake-agy"
        self.fake_bin.write_text(_FAKE_ACP_BIN, encoding="utf-8")
        self.fake_bin.chmod(0o755)
        self.log_path = self.root / "acp_events.jsonl"
        self.sock_path = self.root / "bridge.sock"
        self.ws1 = self.root / "topic_1"
        self.ws2 = self.root / "topic_2"
        self.ws1.mkdir()
        self.ws2.mkdir()

        self._prev_log = os.environ.get("ACP_TEST_LOG")
        self._prev_tok = os.environ.get("TELEGRAM_BOT_TOKEN")
        self._prev_tid = os.environ.get("AGY_TOPIC_ID")
        self._prev_ws = os.environ.get("AGY_WORKSPACE_DIR")
        os.environ["ACP_TEST_LOG"] = str(self.log_path)
        os.environ["TELEGRAM_BOT_TOKEN"] = "123:SHOULD_BE_STRIPPED"
        os.environ["AGY_TOPIC_ID"] = "999"
        os.environ["AGY_WORKSPACE_DIR"] = "/tmp/wrong"

    async def asyncTearDown(self) -> None:
        for k, v in (
            ("ACP_TEST_LOG", self._prev_log),
            ("TELEGRAM_BOT_TOKEN", self._prev_tok),
            ("AGY_TOPIC_ID", self._prev_tid),
            ("AGY_WORKSPACE_DIR", self._prev_ws),
        ):
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v
        self.tmp.cleanup()

    def _events(self) -> list[dict]:
        if not self.log_path.exists():
            return []
        return [
            json.loads(line)
            for line in self.log_path.read_text(encoding="utf-8").splitlines()
            if line.strip()
        ]

    async def test_acp_basic_and_session_reuse(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            updates: list[str] = []
            conv_ids: list[str] = []

            async def on_conv(cid: str) -> None:
                conv_ids.append(cid)

            async def on_prog(desc: str) -> None:
                updates.append(desc)

            res1 = await client.run_turn(
                "hello one",
                self.ws1,
                1,
                on_conversation_id=on_conv,
                on_progress=on_prog,
            )
            self.assertEqual(res1.status, "SUCCESS")
            self.assertEqual(res1.total_tokens, 123)
            self.assertEqual(res1.final_text, f"ACP:{res1.conversation_id}:hello one")
            self.assertEqual(updates[0], "🚀 Starting agy service...")
            self.assertIn("🧠 Thinking...", updates)
            self.assertGreater(updates.index("🧠 Thinking..."), 0)
            self.assertFalse(any("Checking workspace" in u or "💭" in u for u in updates))
            self.assertTrue(any("Reading `notes.md`" in u for u in updates))
            self.assertEqual(conv_ids, [res1.conversation_id])

            updates2: list[str] = []

            async def on_prog2(desc: str) -> None:
                updates2.append(desc)

            res2 = await client.run_turn(
                "hello two",
                self.ws1,
                1,
                conversation_id=res1.conversation_id,
                on_progress=on_prog2,
            )
            self.assertEqual(res2.conversation_id, res1.conversation_id)
            self.assertEqual(res2.final_text, f"ACP:{res1.conversation_id}:hello two")
            self.assertNotIn("🚀 Starting agy service...", updates2)
            self.assertEqual(updates2[0], "🧠 Thinking...")

            updates_compact: list[str] = []

            async def on_prog_compact(desc: str) -> None:
                updates_compact.append(desc)

            res_compact = await client.run_turn(
                "/compact",
                self.ws1,
                1,
                conversation_id=res1.conversation_id,
                on_progress=on_prog_compact,
                thinking_status="🗜 Compacting conversation...",
            )
            self.assertEqual(res_compact.status, "SUCCESS")
            self.assertEqual(updates_compact[0], "🗜 Compacting conversation...")
            self.assertNotIn("🧠 Thinking...", updates_compact)

            updates_cancel: list[str] = []

            async def on_prog_cancel(desc: str) -> None:
                updates_cancel.append(desc)

            res_cancel = await client.run_turn(
                "never dispatched",
                self.ws1,
                1,
                conversation_id=res1.conversation_id,
                on_start=lambda h: h.cancel(),
                on_progress=on_prog_cancel,
            )
            self.assertTrue(res_cancel.cancelled)
            self.assertFalse(res_cancel.dispatched)
            self.assertEqual(updates_cancel, [])

            evs = self._events()
            startup = [e for e in evs if e.get("event") == "startup"]
            self.assertEqual(len(startup), 1)
            self.assertFalse(startup[0]["has_tg_token"])
            self.assertFalse(startup[0]["has_topic_id"])
            self.assertFalse(startup[0]["has_ws_dir"])
            self.assertEqual(startup[0]["sock"], str(self.sock_path))
            self.assertEqual(sum(1 for e in evs if e.get("method") == "session/new"), 1)
            self.assertEqual(sum(1 for e in evs if e.get("method") == "session/resume"), 0)
        finally:
            await client.stop()

    async def test_acp_parallel_sessions_and_per_session_models(self) -> None:
        barrier_dir = self.root / "barrier"
        barrier_dir.mkdir()
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            r1, r2 = await asyncio.gather(
                client.run_turn(
                    f"BARRIER:{barrier_dir}",
                    self.ws1,
                    1,
                    model_spec={"model": "gemini-4-neon-high"},
                ),
                client.run_turn(
                    f"BARRIER:{barrier_dir}",
                    self.ws2,
                    2,
                    model_spec={"model": "claude-opus-5-5-high"},
                ),
            )
            self.assertEqual(r1.final_text, "done:gemini-4-neon-high")
            self.assertEqual(r2.final_text, "done:claude-opus-5-5-high")
            self.assertNotEqual(r1.conversation_id, r2.conversation_id)
            pids = {e["pid"] for e in self._events()}
            self.assertEqual(len(pids), 1)
        finally:
            await client.stop()

    async def test_acp_resume_and_fallback_to_new(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            r1 = await client.run_turn("hi", self.ws1, 1, conversation_id="conv-existing")
            self.assertEqual(r1.conversation_id, "conv-existing")
            self.assertEqual(r1.final_text, "ACP:conv-existing:hi")

            r2 = await client.run_turn("hi", self.ws2, 2, conversation_id="conv-expired")
            self.assertNotEqual(r2.conversation_id, "conv-expired")
            self.assertTrue(r2.conversation_id.startswith("acp-sess-"))
        finally:
            await client.stop()

    async def test_acp_cancel(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            handles = []
            task = asyncio.create_task(
                client.run_turn(
                    "SLEEP_CANCEL",
                    self.ws1,
                    1,
                    on_start=handles.append,
                )
            )
            deadline = asyncio.get_running_loop().time() + 5.0
            while not handles and asyncio.get_running_loop().time() < deadline:
                await asyncio.sleep(0.02)
            self.assertEqual(len(handles), 1)
            await asyncio.sleep(0.05)
            handles[0].cancel()
            res = await task
            self.assertTrue(res.cancelled)
            self.assertEqual(res.status, "CANCELLED")
            self.assertTrue(any(e.get("method") == "session/cancel" for e in self._events()))
        finally:
            await client.stop()

    async def test_acp_ask_question_capture_and_followup(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            r1 = await client.run_turn("ASK_Q", self.ws1, 1)
            self.assertEqual(r1.status, "SUCCESS")
            self.assertEqual(r1.final_text, "Intro before question.")
            self.assertIsNotNone(r1.pending_questions)
            assert r1.pending_questions is not None
            self.assertEqual(r1.pending_questions[0]["question"], "Favorite fruit?")
            self.assertEqual(
                r1.pending_questions[0]["options"], ["(Recommended) Apple", "Banana"]
            )
            self.assertFalse(r1.pending_questions[0]["is_multi_select"])

            r2 = await client.run_turn("Banana", self.ws1, 1, conversation_id=r1.conversation_id)
            self.assertIsNone(r2.pending_questions)
            self.assertEqual(r2.final_text, "Chose Banana")
        finally:
            await client.stop()

    async def test_acp_crash_recovery(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            r_ok = await client.run_turn("before crash", self.ws1, 1)
            cid = r_ok.conversation_id
            r_crash = await client.run_turn("CRASH", self.ws1, 1, conversation_id=cid)
            self.assertEqual(r_crash.status, "ERROR")
            self.assertIsNotNone(r_crash.error)

            r_after = await client.run_turn("after crash", self.ws1, 1, conversation_id=cid)
            self.assertEqual(r_after.status, "SUCCESS")
            self.assertEqual(r_after.conversation_id, cid)
            resumes = [e for e in self._events() if e.get("method") == "session/resume"]
            self.assertEqual(len(resumes), 1)
            startups = [e for e in self._events() if e.get("event") == "startup"]
            self.assertEqual(len(startups), 2)
        finally:
            await client.stop()

    async def test_acp_idle_crash_transparent_reconnect(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            r1 = await client.run_turn("before idle crash", self.ws1, 1)
            self.assertEqual(r1.status, "SUCCESS")
            assert client._proc is not None
            pid1 = client._proc.pid

            # Kill the idle ACP process between turns, wait for kernel exit without
            # reaping it, then immediately dispatch turn 2.
            os.kill(pid1, signal.SIGKILL)
            os.waitid(os.P_PID, pid1, os.WEXITED | os.WNOWAIT)
            r2 = await client.run_turn(
                "after idle crash", self.ws1, 1, conversation_id=r1.conversation_id
            )
            self.assertEqual(r2.status, "SUCCESS")
            self.assertIsNone(r2.error)
            self.assertEqual(r2.conversation_id, r1.conversation_id)
            self.assertEqual(
                r2.final_text, f"ACP:{r1.conversation_id}:after idle crash"
            )
            assert client._proc is not None
            self.assertNotEqual(client._proc.pid, pid1)

            # Deterministic pre-dispatch setup failure retries once cleanly.
            orig_ensure_session = client._ensure_session
            calls = 0

            async def _flaky_ensure_session(ws: Path, cid: str | None) -> str:
                nonlocal calls
                calls += 1
                if calls == 1:
                    raise AcpProcessError("simulated idle pipe drop")
                return await orig_ensure_session(ws, cid)

            with mock.patch.object(
                client, "_ensure_session", side_effect=_flaky_ensure_session
            ):
                r3 = await client.run_turn(
                    "setup retry", self.ws1, 1, conversation_id=r1.conversation_id
                )
            self.assertEqual(calls, 2)
            self.assertEqual(r3.status, "SUCCESS")
            self.assertIsNone(r3.error)
            self.assertEqual(r3.final_text, f"ACP:{r1.conversation_id}:setup retry")
        finally:
            await client.stop()

    async def test_hybrid_routing_custom_orchestrator_fallback(self) -> None:
        settings_file = self.root / "settings.json"
        settings_file.write_text(
            json.dumps(
                {
                    "orchestrator": {
                        "planner": "Gemini Neon (Medium)",
                        "executor": "Gemini Helium (Medium)",
                    }
                }
            ),
            encoding="utf-8",
        )
        runner = AgyRunner(
            agy_bin=str(self.fake_bin),
            sock_path=self.sock_path,
            use_acp=True,
            settings_path=settings_file,
        )
        try:
            presets = DEFAULT_MODELS_CONFIG["presets"]
            r1 = await runner.run_turn(
                "default orch",
                self.ws1,
                1,
                model_spec=presets["orchestrator-neon-medium-helium-medium"],
            )
            self.assertTrue(r1.final_text.startswith("ACP:"))

            r2 = await runner.run_turn(
                "standalone",
                self.ws1,
                1,
                conversation_id=r1.conversation_id,
                model_spec=presets["gemini-4-neon-high"],
            )
            self.assertEqual(r2.final_text, f"ACP:{r1.conversation_id}:standalone")

            r3 = await runner.run_turn(
                "custom claude",
                self.ws1,
                1,
                conversation_id=r1.conversation_id,
                model_spec=presets["orchestrator-opus-high-sonnet-medium"],
            )
            self.assertEqual(r3.final_text, "CLI reply: custom claude")
            self.assertTrue(any(e.get("method") == "session/close" for e in self._events()))
            cli_calls = (self.ws1 / "cli_calls.jsonl").read_text(encoding="utf-8")
            self.assertIn("Claude Opus 5.5 (High)", cli_calls)
        finally:
            await runner.stop()

    async def test_acp_mid_turn_text_flushes_on_tool_and_idle(self) -> None:
        trace_path = self.root / "midturn_trace.jsonl"
        trace = TraceLogger(trace_path)
        client = AcpClient(
            agy_bin=str(self.fake_bin), sock_path=self.sock_path, trace=trace
        )
        try:
            mid_turn: list[str] = []
            mid_turn_reasons: list[str] = []

            async def _on_mid(text: str, reason: str = "") -> None:
                mid_turn.append(text)
                mid_turn_reasons.append(reason)

            res = await client.run_turn(
                "MIDTURN_WAIT",
                self.ws1,
                1,
                on_mid_turn_text=_on_mid,
                mid_turn_text_idle_seconds=0.1,
            )
            self.assertEqual(res.status, "SUCCESS")
            self.assertEqual(
                mid_turn, ["Before tool update.", "Waiting on background task..."]
            )
            self.assertEqual(mid_turn_reasons, ["tool", "idle"])
            self.assertEqual(res.delivered_mid_turn_count, 2)
            self.assertEqual(res.final_text, "Final summary.")

            evs = [
                json.loads(line)
                for line in trace_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            # Only the step that emitted usage_update while text was pending arms the idle timer.
            self.assertEqual(
                sum(1 for e in evs if e.get("event") == "mid_turn_idle_armed"), 1
            )
            self.assertEqual(
                sum(1 for e in evs if e.get("event") == "mid_turn_idle_fired"), 1
            )
            flushes = [e for e in evs if e.get("event") == "mid_turn_flush"]
            self.assertEqual([f.get("reason") for f in flushes], ["tool", "idle"])

            mid_turn_q: list[str] = []

            async def _on_mid_q(text: str, _reason: str = "") -> None:
                mid_turn_q.append(text)

            res_q = await client.run_turn(
                "ASK_Q",
                self.ws1,
                1,
                on_mid_turn_text=_on_mid_q,
                mid_turn_text_idle_seconds=0.1,
            )
            self.assertEqual(mid_turn_q, [])
            self.assertIsNotNone(res_q.pending_questions)
            self.assertEqual(res_q.final_text, "Intro before question.")
        finally:
            await client.stop()
            trace.close()

    async def test_acp_streaming_stall_does_not_split_and_step_boundary_flushes(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            stall_mid: list[str] = []

            async def _on_stall(text: str, _reason: str = "") -> None:
                stall_mid.append(text)

            res_stall = await client.run_turn(
                "STREAM_STALL",
                self.ws1,
                1,
                on_mid_turn_text=_on_stall,
                mid_turn_text_idle_seconds=0.1,
            )
            self.assertEqual(res_stall.status, "SUCCESS")
            self.assertEqual(stall_mid, [])
            self.assertEqual(res_stall.delivered_mid_turn_count, 0)
            self.assertEqual(res_stall.final_text, "**לא מותקנים גלובלית**")

            step_mid: list[str] = []
            step_reasons: list[str] = []

            async def _on_step(text: str, reason: str = "") -> None:
                step_mid.append(text)
                step_reasons.append(reason)

            res_step = await client.run_turn(
                "STEP_BOUNDARY",
                self.ws1,
                1,
                on_mid_turn_text=_on_step,
                mid_turn_text_idle_seconds=0.5,
            )
            self.assertEqual(res_step.status, "SUCCESS")
            self.assertEqual(step_mid, ["Step 1 complete."])
            self.assertEqual(step_reasons, ["step_boundary"])
            self.assertEqual(res_step.delivered_mid_turn_count, 1)
            self.assertEqual(res_step.final_text, "Step 2 final.")
        finally:
            await client.stop()

    async def test_acp_request_timeout_raises_descriptive_error(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            await client.ensure_started()
            with self.assertRaises(TimeoutError) as cm:
                await client._request("session/hang", {}, timeout=0.1)
            self.assertIn("ACP session/hang timed out after 0.1s", str(cm.exception))
        finally:
            await client.stop()

    async def test_acp_recycles_on_binary_update_and_defers_while_active(self) -> None:
        trace_path = self.root / "recycle_trace.jsonl"
        trace = TraceLogger(trace_path)
        client = AcpClient(
            agy_bin=str(self.fake_bin), sock_path=self.sock_path, trace=trace
        )
        try:
            r1 = await client.run_turn("first", self.ws1, 1)
            self.assertEqual(r1.status, "SUCCESS")
            assert client._proc is not None
            pid1 = client._proc.pid

            # Atomically replace fake binary on disk -> next turn recycles idle process.
            tmp_bin = self.root / "fake-agy.v2"
            tmp_bin.write_text(_FAKE_ACP_BIN + "\n# v2\n", encoding="utf-8")
            tmp_bin.chmod(0o755)
            tmp_bin.replace(self.fake_bin)
            self.assertTrue(client.is_binary_updated())

            r2 = await client.run_turn("second", self.ws1, 1)
            self.assertEqual(r2.status, "SUCCESS")
            assert client._proc is not None
            pid2 = client._proc.pid
            self.assertNotEqual(pid2, pid1)

            # While a turn is actively running, binary update defers recycle until exit.
            hold_file = self.root / "release.flag"
            hold_task = asyncio.create_task(client.run_turn(f"HOLD:{hold_file}", self.ws1, 1))
            deadline = time.monotonic() + 5.0
            while time.monotonic() < deadline:
                if any(
                    e.get("method") == "session/prompt" and "HOLD:" in str(e.get("prompt", ""))
                    for e in self._events()
                ):
                    break
                await asyncio.sleep(0.02)
            tmp_bin3 = self.root / "fake-agy.v3"
            tmp_bin3.write_text(_FAKE_ACP_BIN + "\n# v3\n", encoding="utf-8")
            tmp_bin3.chmod(0o755)
            tmp_bin3.replace(self.fake_bin)
            self.assertFalse(await client.recycle_if_stale(reason="mid_turn_check"))
            self.assertTrue(client.is_running)
            assert client._proc is not None
            self.assertEqual(client._proc.pid, pid2)

            hold_file.write_text("go", encoding="utf-8")
            r_hold = await hold_task
            self.assertEqual(r_hold.status, "SUCCESS")
            self.assertFalse(client.is_running)

            r3 = await client.run_turn("third", self.ws1, 1)
            self.assertEqual(r3.status, "SUCCESS")
            assert client._proc is not None
            self.assertNotEqual(client._proc.pid, pid2)
        finally:
            await client.stop()
            trace.close()

    async def test_acp_promotes_inline_runtime_error_banner_to_error(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            res = await client.run_turn("INLINE_ERR", self.ws1, 1)
            self.assertEqual(res.status, "ERROR")
            self.assertEqual(res.final_text, "")
            self.assertIn("MODEL_PLACEHOLDER_M537", res.error or "")
        finally:
            await client.stop()

    async def test_status_snapshot_reports_version_uptime_sessions_and_stale(self) -> None:
        client = AcpClient(agy_bin=str(self.fake_bin), sock_path=self.sock_path)
        try:
            snap_init = client.status_snapshot()
            self.assertTrue(snap_init.enabled)
            self.assertFalse(snap_init.running)

            r = await client.run_turn("hello status", self.ws1, 1)
            self.assertEqual(r.status, "SUCCESS")

            snap_live = client.status_snapshot()
            self.assertTrue(snap_live.enabled)
            self.assertTrue(snap_live.running)
            self.assertEqual(snap_live.version, "1.5.31")
            self.assertIsNotNone(snap_live.pid)
            self.assertGreaterEqual(snap_live.sessions, 1)
            self.assertIsNotNone(snap_live.uptime_seconds)
            self.assertFalse(snap_live.binary_updated)

            tmp_bin = self.root / "fake-agy.v2"
            tmp_bin.write_text(_FAKE_ACP_BIN + "\n# v2\n", encoding="utf-8")
            tmp_bin.chmod(0o755)
            tmp_bin.replace(self.fake_bin)

            snap_stale = client.status_snapshot()
            self.assertTrue(snap_stale.running)
            self.assertTrue(snap_stale.binary_updated)

            await client.stop()
            snap_stopped = client.status_snapshot()
            self.assertFalse(snap_stopped.running)
        finally:
            await client.stop()

    async def test_acp_run_turn_computes_cost_and_traces_breakdown(self) -> None:
        from unittest import mock
        from agy_bridge.core.trace import TraceLogger

        usage_script = '''#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        res = {"protocolVersion": 1, "agentInfo": {"name": "Fake", "version": "1.6.1"}}
    elif method == "session/new":
        res = {"sessionId": "sid-cost-1", "models": {"currentModelId": "gemini-helium-low"}}
    elif method == "session/set_model":
        res = {}
    elif method == "session/prompt":
        sys.stdout.write(json.dumps({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "sid-cost-1",
                "update": {
                    "sessionUpdate": "usage_update",
                    "used": 2100,
                    "size": 1048576,
                    "_meta": {"antigravity": {"turnUsage": {
                        "inputTokens": 2000,
                        "cachedReadTokens": 4000,
                        "outputTokens": 100,
                        "thoughtTokens": 40,
                        "totalTokens": 2100,
                    }}},
                },
            },
        }) + "\\n")
        sys.stdout.write(json.dumps({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "sid-cost-1",
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "ok"}},
            },
        }) + "\\n")
        sys.stdout.flush()
        # Omit usage from prompt result to also verify fallback to turnUsage
        res = {"stopReason": "end_turn"}
    elif method == "session/close":
        res = {}
    else:
        res = {}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}) + "\\n")
    sys.stdout.flush()
'''
        fake_usage_bin = self.root / "fake-acp-usage"
        fake_usage_bin.write_text(usage_script, encoding="utf-8")
        fake_usage_bin.chmod(0o755)
        trace_path = self.root / "cost_trace.jsonl"
        trace = TraceLogger(trace_path)
        client = AcpClient(agy_bin=str(fake_usage_bin), sock_path=self.sock_path, trace=trace)
        try:
            with mock.patch.dict(os.environ, {"AGY_MODEL_PRICING_PATH": str(self.root / "missing.json")}):
                res = await client.run_turn(
                    "cost check",
                    self.ws1,
                    7,
                    model_spec={"model": "gemini-helium-low"},
                )
        finally:
            await client.stop()
            trace.close()

        self.assertEqual(res.status, "SUCCESS")
        self.assertEqual(res.model, "gemini-helium-low")
        self.assertEqual(res.total_tokens, 2100)
        self.assertEqual(res.context_used, 2100)
        self.assertEqual(res.context_size, 1048576)
        self.assertEqual(
            res.token_usage,
            {"input": 2000, "cache_read": 4000, "output": 100, "thinking": 40, "total": 2100},
        )
        assert res.cost_usd is not None
        self.assertFalse(res.cost_usd["estimated"])
        expected_usd = (2000 * 1.5 + 4000 * 0.075 + 100 * 7.5) / 1e6
        self.assertAlmostEqual(res.cost_usd["total_usd"], expected_usd, places=6)

        trace_evs = [json.loads(l) for l in trace_path.read_text(encoding="utf-8").splitlines() if l.strip()]
        done_evs = [e for e in trace_evs if e.get("event") == "prompt_done"]
        self.assertEqual(len(done_evs), 1)
        self.assertEqual(done_evs[0]["model"], "gemini-helium-low")
        self.assertEqual(done_evs[0]["context_used"], 2100)
        self.assertEqual(done_evs[0]["context_size"], 1048576)
        self.assertAlmostEqual(done_evs[0]["cost_usd"], expected_usd, places=6)
        self.assertEqual(done_evs[0]["token_usage"]["cache_read"], 4000)

    async def test_acp_session_context_cache_and_clear(self) -> None:
        script = '''#!/usr/bin/env python3
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        res = {"protocolVersion": 1, "agentInfo": {"name": "Fake", "version": "1.6.1"}}
    elif method == "session/new":
        res = {"sessionId": "sid-ctx-1", "models": {"currentModelId": "gemini-helium-low"}}
    elif method == "session/prompt":
        sys.stdout.write(json.dumps({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "sid-ctx-1",
                "update": {"sessionUpdate": "usage_update", "used": 12345, "size": 1048576},
            },
        }) + "\\n")
        sys.stdout.write(json.dumps({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {
                "sessionId": "sid-ctx-1",
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "ok"}},
            },
        }) + "\\n")
        sys.stdout.flush()
        res = {"stopReason": "end_turn"}
    elif method == "session/close":
        res = {}
    else:
        res = {}
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", "id": mid, "result": res}) + "\\n")
    sys.stdout.flush()
'''
        fake_ctx_bin = self.root / "fake-acp-ctx"
        fake_ctx_bin.write_text(script, encoding="utf-8")
        fake_ctx_bin.chmod(0o755)
        client = AcpClient(agy_bin=str(fake_ctx_bin), sock_path=self.sock_path)
        try:
            res = await client.run_turn("ctx", self.ws1, 1)
            self.assertEqual(res.context_used, 12345)
            self.assertEqual(res.context_size, 1048576)

            cached = client.get_session_context("sid-ctx-1")
            assert cached is not None
            self.assertEqual(cached[0], 12345)
            self.assertEqual(cached[1], 1048576)

            client.clear_session_context("sid-ctx-1", keep_size=True)
            cleared = client.get_session_context("sid-ctx-1")
            assert cleared is not None
            self.assertIsNone(cleared[0])
            self.assertEqual(cleared[1], 1048576)

            await client.close_session("sid-ctx-1")
            self.assertIsNone(client.get_session_context("sid-ctx-1"))
        finally:
            await client.stop()

    async def test_acp_run_turn_uses_transcript_per_model_cost(self) -> None:
        from unittest import mock

        brain_dir = self.root / "brain"
        sid = "sid-orch-exact"
        tpath = brain_dir / sid / ".system_generated" / "logs" / "transcript.jsonl"
        tpath.parent.mkdir(parents=True, exist_ok=True)
        # Pre-existing prior turn row that must be ignored via snapshot offset
        tpath.write_text(
            json.dumps({
                "type": "PLANNER_RESPONSE",
                "model": "gemini-pro-orchestrator-neon",
                "input_tokens": 999999,
                "cache_read_tokens": 0,
                "output_tokens": 99999,
            }) + "\n",
            encoding="utf-8",
        )

        orch_script = f'''#!/usr/bin/env python3
import json, pathlib, sys
tpath = pathlib.Path({str(tpath)!r})
for line in sys.stdin:
    msg = json.loads(line)
    mid = msg.get("id")
    method = msg.get("method")
    if method == "initialize":
        res = {{"protocolVersion": 1, "agentInfo": {{"name": "Fake", "version": "1.6.1"}}}}
    elif method == "session/new":
        res = {{"sessionId": "{sid}", "models": {{"currentModelId": "gemini-pro-orchestrator-neon"}}}}
    elif method == "session/set_model":
        res = {{}}
    elif method == "session/prompt":
        with tpath.open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({{"type": "PLANNER_RESPONSE", "model": "gemini-pro-orchestrator-neon", "input_tokens": 10000, "cache_read_tokens": 50000, "output_tokens": 2000}}) + "\\n")
            fh.write(json.dumps({{"type": "PLANNER_RESPONSE", "model": "gemini-flash-worker-agy", "input_tokens": 20000, "cache_read_tokens": 100000, "output_tokens": 4000}}) + "\\n")
        sys.stdout.write(json.dumps({{
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {{
                "sessionId": "{sid}",
                "update": {{"sessionUpdate": "agent_message_chunk", "content": {{"type": "text", "text": "done"}}}},
            }},
        }}) + "\\n")
        sys.stdout.flush()
        res = {{
            "stopReason": "end_turn",
            "usage": {{
                "inputTokens": 30000,
                "cachedReadTokens": 150000,
                "outputTokens": 6000,
                "thoughtTokens": 3000,
                "totalTokens": 186000,
            }},
        }}
    else:
        res = {{}}
    sys.stdout.write(json.dumps({{"jsonrpc": "2.0", "id": mid, "result": res}}) + "\\n")
    sys.stdout.flush()
'''
        fake_bin = self.root / "fake-acp-orch-exact"
        fake_bin.write_text(orch_script, encoding="utf-8")
        fake_bin.chmod(0o755)
        client = AcpClient(agy_bin=str(fake_bin), sock_path=self.sock_path, brain_dir=brain_dir)
        try:
            with mock.patch.dict(os.environ, {"AGY_MODEL_PRICING_PATH": str(self.root / "missing.json")}):
                res = await client.run_turn(
                    "multi-model",
                    self.ws1,
                    9,
                    model_spec={
                        "model": "gemini-pro-orchestrator-neon",
                        "orchestrator": {
                            "planner": "Gemini 4 Neon (Medium)",
                            "executor": "Gemini 4 Hydrogen (Medium)",
                        },
                    },
                )
        finally:
            await client.stop()

        assert res.cost_usd is not None
        self.assertFalse(res.cost_usd["estimated"])
        self.assertEqual(res.cost_usd["source"], "transcript")
        self.assertEqual(len(res.cost_usd["by_model"]), 2)
        self.assertEqual([m["model"] for m in res.cost_usd["by_model"]], ["gemini-4-neon", "gemini-4-hydrogen"])
        neon_usd = (10000 * 3.0 + 50000 * 0.15 + 2000 * 15.0) / 1e6
        hyd_usd = (20000 * 1.5 + 100000 * 0.075 + 4000 * 7.5) / 1e6
        self.assertAlmostEqual(res.cost_usd["total_usd"], neon_usd + hyd_usd, places=6)


if __name__ == "__main__":
    unittest.main()
