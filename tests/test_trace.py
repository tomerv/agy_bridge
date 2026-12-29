"""Tests for rotating JSONL trace logging across ACP, config, status, and bridge."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import sys
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

BRIDGE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BRIDGE_DIR))
TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))
from _test_logging import configure_test_logging  # noqa: E402

configure_test_logging()

from agy_bridge.agy.acp import AcpClient  # noqa: E402
from agy_bridge.core.app import AgyBridge, TopicState, _TurnStatusUpdater  # noqa: E402
from agy_bridge.core.config import DEFAULT_MODELS_CONFIG, BridgeConfig  # noqa: E402
from agy_bridge.core.trace import TraceLogger, preview_text  # noqa: E402

_FAKE_ACP_TRACE_BIN = """#!/usr/bin/env python3
import json
import sys
import threading
import time

write_lock = threading.Lock()
sessions = {}
seq = [0]

def send(obj):
    with write_lock:
        print(json.dumps(obj), flush=True)

def handle_prompt(req_id, params):
    sid = params["sessionId"]
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "agent_thought_chunk", "content": {"type": "text", "text": "Checking files"}}
    }})
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "tool_call", "toolCallId": "tc-1", "name": "run_command", "status": "in_progress", "args": {"CommandLine": "echo SECRET_CMD", "toolSummary": "Check"}}
    }})
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "tool_call_update", "toolCallId": "tc-1", "name": "run_command", "status": "completed", "args": {}}
    }})
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "Working on answer"}}
    }})
    time.sleep(0.15)
    send({"jsonrpc": "2.0", "method": "session/update", "params": {
        "sessionId": sid,
        "update": {"sessionUpdate": "usage_update", "used": 100, "size": 1000}
    }})
    send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn", "usage": {"totalTokens": 12}}})

for raw in sys.stdin:
    line = raw.strip()
    if not line:
        continue
    msg = json.loads(line)
    m = msg.get("method")
    rid = msg.get("id")
    p = msg.get("params") or {}
    if m == "initialize":
        send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1, "agentCapabilities": {"loadSession": True}}})
    elif m == "session/new":
        seq[0] += 1
        sid = f"trace-sess-{seq[0]}"
        sessions[sid] = {"cwd": p.get("cwd", "")}
        send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid, "models": {"currentModelId": "gemini-pro-orchestrator-neon"}}})
    elif m == "session/prompt":
        threading.Thread(target=handle_prompt, args=(rid, p), daemon=True).start()
"""


class TraceLoggerTest(unittest.TestCase):
    def test_disabled_when_path_is_none(self) -> None:
        tl = TraceLogger(None)
        self.assertFalse(tl.enabled)
        tl.log("bridge", "noop", tid=1)
        tl.close()
        tl.close()

    def test_preview_and_rotation_and_permissions(self) -> None:
        self.assertEqual(preview_text("  hello \n  world  ", limit=50), "hello world")
        trunc = preview_text("alpha beta gamma delta", limit=10)
        self.assertLessEqual(len(trunc), 10)
        self.assertTrue(trunc.endswith("…"))

        with tempfile.TemporaryDirectory() as td:
            log_path = Path(td) / "sub" / "trace.jsonl"
            tl = TraceLogger(log_path, max_bytes=260, backup_count=2)
            try:
                self.assertEqual(log_path.stat().st_mode & 0o777, 0o600)
                for idx in range(10):
                    tl.log(
                        "acp",
                        "stream_update",
                        tid=42,
                        sid="conv-1",
                        idx=idx,
                        ignored=None,
                        note="padding_text_for_rotation",
                    )
            finally:
                tl.close()

            rotated = log_path.with_name("trace.jsonl.1")
            self.assertTrue(rotated.exists())
            files = [rotated, log_path]
            parsed = []
            for f in files:
                for ln in f.read_text(encoding="utf-8").splitlines():
                    parsed.append(json.loads(ln))
            self.assertTrue(parsed)
            first = parsed[0]
            for key in ("ts", "mono", "src", "event", "tid", "sid"):
                self.assertIn(key, first)
            self.assertEqual(first["src"], "acp")
            self.assertEqual(first["event"], "stream_update")
            self.assertEqual(first["tid"], 42)
            self.assertEqual(first["sid"], "conv-1")
            self.assertNotIn("ignored", first)

    def test_configure_test_logging_suppresses_last_resort_warnings(self) -> None:
        configure_test_logging()
        bridge_logger = logging.getLogger("agy-bridge")
        test_handlers = [
            h for h in bridge_logger.handlers if getattr(h, "_agy_test_handler", False)
        ]
        self.assertEqual(len(test_handlers), 1)
        self.assertEqual(test_handlers[0].level, logging.ERROR)
        with self.assertLogs("agy-bridge", level="INFO") as captured:
            bridge_logger.warning("expected warning for capture")
        self.assertEqual(len(captured.output), 1)

    def test_logger_mirroring_without_file_and_no_global_trace_logger(self) -> None:
        mirror_logger = logging.getLogger("agy-bridge.test_mirror")
        tl_off = TraceLogger(None)
        with self.assertLogs("agy-bridge.test_mirror", level="INFO") as cap:
            tl_off.log(
                "bridge",
                "ping",
                tid=1,
                logger=mirror_logger,
                preview="secret preview",
                count=3,
            )
        self.assertEqual(cap.output, ["INFO:agy-bridge.test_mirror:bridge ping tid=1 count=3"])
        self.assertNotIn("secret preview", cap.output[0])

        with tempfile.TemporaryDirectory() as td:
            log_path = Path(td) / "trace.jsonl"
            before_keys = set(logging.Logger.manager.loggerDict.keys())
            tl_on = TraceLogger(log_path)
            try:
                tl_on.log("bridge", "ping", tid=2, logger=mirror_logger, preview="secret")
                after_keys = set(logging.Logger.manager.loggerDict.keys())
                new_trace_loggers = [
                    k for k in (after_keys - before_keys) if k.startswith("agy-bridge.trace.")
                ]
                self.assertEqual(new_trace_loggers, [])
            finally:
                tl_on.close()
            rows = [json.loads(ln) for ln in log_path.read_text(encoding="utf-8").splitlines()]
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["preview"], "secret")


class ConfigTraceTest(unittest.TestCase):
    def test_trace_log_path_defaults_and_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            env_file = root / "bridge.env"
            env_file.write_text(
                "TELEGRAM_BOT_TOKEN=123:XYZ\nALLOWED_USER_ID=42\nALLOWED_CHAT_ID=-10099\n",
                encoding="utf-8",
            )
            cfg_file = root / "config.json"
            cfg_file.write_text("{}", encoding="utf-8")
            db_path = root / "state" / "sessions.db"

            saved = {
                k: os.environ.pop(k)
                for k in (
                    "TELEGRAM_BOT_TOKEN",
                    "ALLOWED_USER_ID",
                    "ALLOWED_CHAT_ID",
                    "AGY_BRIDGE_DB",
                    "AGY_BRIDGE_TRACE_LOG",
                )
                if k in os.environ
            }
            try:
                os.environ["AGY_BRIDGE_DB"] = str(db_path)
                cfg_default = BridgeConfig.from_env(env_file=env_file, config_file=cfg_file)
                self.assertEqual(cfg_default.trace_log_path, root / "state" / "trace.jsonl")

                os.environ["AGY_BRIDGE_TRACE_LOG"] = str(root / "custom" / "my_trace.jsonl")
                cfg_custom = BridgeConfig.from_env(env_file=env_file, config_file=cfg_file)
                self.assertEqual(cfg_custom.trace_log_path, root / "custom" / "my_trace.jsonl")

                for disabled in ("off", "none", "false", "0", ""):
                    os.environ["AGY_BRIDGE_TRACE_LOG"] = disabled
                    cfg_off = BridgeConfig.from_env(env_file=env_file, config_file=cfg_file)
                    self.assertIsNone(cfg_off.trace_log_path)
            finally:
                for k in (
                    "TELEGRAM_BOT_TOKEN",
                    "ALLOWED_USER_ID",
                    "ALLOWED_CHAT_ID",
                    "AGY_BRIDGE_DB",
                    "AGY_BRIDGE_TRACE_LOG",
                ):
                    os.environ.pop(k, None)
                os.environ.update(saved)


class AcpClientTraceTest(unittest.IsolatedAsyncioTestCase):
    async def test_acp_client_logs_stream_idle_flush_and_turn_events(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            fake_bin = root / "fake-acp"
            fake_bin.write_text(_FAKE_ACP_TRACE_BIN, encoding="utf-8")
            fake_bin.chmod(0o755)
            ws = root / "ws"
            ws.mkdir()
            trace_path = root / "trace.jsonl"
            trace = TraceLogger(trace_path)
            client = AcpClient(
                agy_bin=str(fake_bin),
                sock_path=root / "bridge.sock",
                trace=trace,
            )
            mid_msgs: list[str] = []

            async def on_mid(text: str, _reason: str = "") -> None:
                mid_msgs.append(text)

            try:
                res = await client.run_turn(
                    "hello trace",
                    ws,
                    77,
                    on_mid_turn_text=on_mid,
                    mid_turn_text_idle_seconds=0.05,
                )
                self.assertEqual(res.status, "SUCCESS")
                self.assertEqual(mid_msgs, ["Working on answer"])
            finally:
                await client.stop()
                trace.close()

            raw_text = trace_path.read_text(encoding="utf-8")
            self.assertNotIn("SECRET_CMD", raw_text)
            records = [json.loads(line) for line in raw_text.splitlines() if line.strip()]
            events = [r["event"] for r in records]
            for expected in (
                "acp_start_begin",
                "acp_start_ready",
                "session_setup_begin",
                "session_setup_ready",
                "prompt_dispatch",
                "mid_turn_idle_armed",
                "mid_turn_idle_fired",
                "mid_turn_flush",
                "prompt_rpc_returned",
                "prompt_done",
                "acp_stop",
            ):
                self.assertIn(expected, events)

            stream_recs = [r for r in records if r["event"] == "stream_update"]
            stream_kinds = [r.get("update_kind") for r in stream_recs]
            for expected_kind in (
                "agent_thought_chunk",
                "tool_call",
                "tool_call_update",
                "agent_message_chunk",
                "usage_update",
            ):
                self.assertIn(expected_kind, stream_kinds)
            self.assertTrue(all(r.get("tid") == 77 for r in stream_recs))
            self.assertTrue(all(r.get("sid") == "trace-sess-1" for r in stream_recs))


class BridgeStatusTraceTest(unittest.IsolatedAsyncioTestCase):
    async def test_bridge_and_status_updater_emit_trace_events(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            trace_path = root / "bridge_trace.jsonl"
            cfg = BridgeConfig(
                bot_token="12345:TEST",
                allowed_user_id=111,
                allowed_chat_id=-100999,
                workspaces_dir=root / "ws",
                db_path=root / "bridge.db",
                sock_path=root / "bridge.sock",
                agy_bin="/bin/true",
                agy_extra_args=[],
                api_base="http://127.0.0.1:1",
                poll_timeout=1,
                media_group_delay=0.15,
                status_throttle=0.05,
                sudo_bin="/bin/true",
                systemctl_bin="/bin/true",
                mid_turn_mode="send-immediately",
                low_quota_threshold_percent=20.0,
                primary_group_name=DEFAULT_MODELS_CONFIG["primary_group_name"],
                default_preset=DEFAULT_MODELS_CONFIG["default_preset"],
                fallback_preset=DEFAULT_MODELS_CONFIG["fallback_preset"],
                model_presets=dict(DEFAULT_MODELS_CONFIG["presets"]),
                trace_log_path=trace_path,
            )
            bridge = AgyBridge(cfg)
            state = bridge._get_topic_state(42)
            if state.worker_task is not None:
                state.worker_task.cancel()
                await asyncio.gather(state.worker_task, return_exceptions=True)
                state.worker_task = None
            state.turn_busy = True
            state.active_kind = "prompt"
            updater = _TurnStatusUpdater(bridge, state)
            msg_seq = [100]

            async def fake_send(*args, **kwargs):
                msg_seq[0] += 1
                return SimpleNamespace(message_id=msg_seq[0])

            try:
                with (
                    mock.patch("agy_bridge.telegram.status_card.send_message_safe", side_effect=fake_send),
                    mock.patch("agy_bridge.telegram.status_card.edit_message_safe", new=mock.AsyncMock(return_value=True)),
                    mock.patch("agy_bridge.core.app.send_message_safe", side_effect=fake_send),
                    mock.patch("agy_bridge.core.app.edit_message_safe", new=mock.AsyncMock(return_value=True)),
                    mock.patch.object(
                        type(bridge.app.bot),
                        "delete_message",
                        new=mock.AsyncMock(return_value=True),
                    ),
                ):
                    await bridge._enqueue_control(42, "compact", "", None)
                    await bridge._enqueue_prompt(42, "steer note")
                    await updater.on_progress("🧠 Thinking...")
                    await asyncio.sleep(0.01)
                    await updater.on_progress("🧠 Thinking...")
                    updater._last_edit_at = 0.0
                    await updater.on_progress("🔍 Reading `app.py`")
                    await asyncio.sleep(0.08)
                    await updater.reset_below_mid_turn("⏳ Working...")
                    await bridge._deliver_final_message(
                        42, updater.status_msg_id, "<b>Done</b>", preview="Done"
                    )
            finally:
                await updater.stop()
                bridge.store.close()
                bridge.trace.close()

            records = [
                json.loads(line)
                for line in trace_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            events = [r["event"] for r in records]
            for expected in (
                "control_enqueued",
                "prompt_enqueued",
                "status_progress",
                "status_sent",
                "status_edited",
                "status_reset_below_mid_turn",
                "status_retired",
                "final_send",
            ):
                self.assertIn(expected, events)
            self.assertEqual(events.count("prompt_enqueued"), 1)
            self.assertEqual(events.count("final_send"), 1)

    async def test_bridge_and_ipc_actions_emit_logs_and_trace_events(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            trace_path = root / "actions_trace.jsonl"
            cfg = BridgeConfig(
                bot_token="12345:TEST",
                allowed_user_id=111,
                allowed_chat_id=-100999,
                workspaces_dir=root / "ws",
                db_path=root / "bridge.db",
                sock_path=root / "bridge.sock",
                agy_bin="/bin/true",
                agy_extra_args=[],
                api_base="http://127.0.0.1:1",
                poll_timeout=1,
                media_group_delay=0.15,
                status_throttle=0.05,
                sudo_bin="/bin/true",
                systemctl_bin="/bin/true",
                mid_turn_mode="send-immediately",
                low_quota_threshold_percent=20.0,
                primary_group_name=DEFAULT_MODELS_CONFIG["primary_group_name"],
                default_preset=DEFAULT_MODELS_CONFIG["default_preset"],
                fallback_preset=DEFAULT_MODELS_CONFIG["fallback_preset"],
                model_presets=dict(DEFAULT_MODELS_CONFIG["presets"]),
                trace_log_path=trace_path,
            )
            bridge = AgyBridge(cfg)
            msg_seq = [200]

            async def fake_send(*args, **kwargs):
                msg_seq[0] += 1
                return SimpleNamespace(message_id=msg_seq[0], date=None, edit_date=None)

            healthy_usage = {
                "groups": [
                    {
                        "name": "Gemini Models",
                        "five_hour_pct": 85.0,
                        "five_hour_reset": "2099-01-01T00:00:00Z",
                        "weekly_pct": 50.0,
                        "weekly_reset": "2099-01-07T00:00:00Z",
                    }
                ]
            }
            preset_key = next(iter(cfg.model_presets))

            try:
                await bridge.ipc.start()
                with (
                    self.assertLogs("agy-bridge", level="INFO") as bridge_logs,
                    self.assertLogs("agy-bridge.ipc", level="INFO") as ipc_logs,
                    mock.patch("agy_bridge.core.app.send_message_safe", side_effect=fake_send),
                    mock.patch("agy_bridge.telegram.commands.send_message_safe", side_effect=fake_send),
                    mock.patch(
                        "agy_bridge.telegram.commands.edit_message_safe",
                        new=mock.AsyncMock(side_effect=fake_send),
                    ),
                    mock.patch("agy_bridge.core.ipc.send_message_safe", side_effect=fake_send),
                    mock.patch.object(
                        bridge.runner,
                        "get_usage",
                        new=mock.AsyncMock(side_effect=[healthy_usage, TimeoutError()]),
                    ),
                ):
                    await bridge._cmd_status(42)
                    await bridge._cmd_usage(42)
                    await bridge._cmd_usage(42)
                    await bridge._cmd_model(42, "")

                    cq = SimpleNamespace(
                        data=f"setmodel:42:{preset_key}",
                        message=SimpleNamespace(message_id=250, date=None, edit_date=None),
                        answer=mock.AsyncMock(),
                    )
                    upd_cb = SimpleNamespace(
                        update_id=10,
                        effective_user=SimpleNamespace(id=111),
                        effective_chat=SimpleNamespace(id=-100999),
                        callback_query=cq,
                    )
                    await bridge._on_callback_query(upd_cb, None)  # type: ignore[arg-type]

                    bridge.store.record_message(
                        201, 42, "bot", "hello", kind="text", full_text="hello"
                    )
                    upd_rx = SimpleNamespace(
                        update_id=11,
                        message_reaction=SimpleNamespace(
                            user=SimpleNamespace(id=111),
                            chat=SimpleNamespace(id=-100999),
                            message_id=201,
                            old_reaction=[],
                            new_reaction=[SimpleNamespace(emoji="👍")],
                        ),
                    )
                    with mock.patch.object(
                        bridge, "_enqueue_prompt", new=mock.AsyncMock()
                    ) as eq_mock:
                        await bridge._on_message_reaction(upd_rx, None)  # type: ignore[arg-type]
                        eq_mock.assert_not_awaited()
                    pending_rx = bridge.store.list_pending_reactions(42)
                    self.assertEqual(len(pending_rx), 1)
                    self.assertEqual(pending_rx[0]["message_id"], 201)
                    self.assertEqual(pending_rx[0]["emoji"], "👍")
                    self.assertEqual(pending_rx[0]["action"], "added")

                    async def _ipc_call(payload: dict[str, object]) -> dict[str, object]:
                        reader, writer = await asyncio.open_unix_connection(
                            str(cfg.sock_path)
                        )
                        writer.write((json.dumps(payload) + "\n").encode("utf-8"))
                        await writer.drain()
                        line = await reader.readline()
                        writer.close()
                        await writer.wait_closed()
                        return json.loads(line.decode("utf-8"))

                    self.assertTrue((await _ipc_call({"action": "list_topics"}))["ok"])
                    self.assertTrue(
                        (
                            await _ipc_call(
                                {"action": "send", "topic": 42, "message": "hi via ipc"}
                            )
                        )["ok"]
                    )
                    self.assertFalse(
                        (await _ipc_call({"action": "unknown_op"}))["ok"]
                    )
            finally:
                state = bridge.topics.get(42)
                if state and state.worker_task is not None:
                    state.worker_task.cancel()
                    await asyncio.gather(state.worker_task, return_exceptions=True)
                await bridge.ipc.stop()
                bridge.store.close()
                bridge.trace.close()

            joined_bridge_logs = "\n".join(bridge_logs.output)
            for marker in (
                "bridge cmd_status",
                "bridge cmd_usage",
                "bridge cmd_model",
                "bridge callback_query",
                "bridge message_reaction",
                "TimeoutError",
            ):
                self.assertIn(marker, joined_bridge_logs)
            self.assertTrue(
                any(
                    "WARNING:agy-bridge:bridge cmd_usage" in ln
                    for ln in bridge_logs.output
                )
            )

            joined_ipc_logs = "\n".join(ipc_logs.output)
            for marker in (
                "ipc list_topics",
                "ipc send",
                "WARNING:agy-bridge.ipc:ipc unknown_op",
            ):
                self.assertIn(marker, joined_ipc_logs)

            records = [
                json.loads(line)
                for line in trace_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            events = [r["event"] for r in records]
            for expected in (
                "cmd_status",
                "cmd_usage",
                "cmd_model",
                "callback_query",
                "message_reaction",
                "list_topics",
                "send",
                "unknown_op",
            ):
                self.assertIn(expected, events)
            ipc_evs = [r for r in records if r["src"] == "ipc"]
            self.assertEqual([r["event"] for r in ipc_evs], ["list_topics", "send", "unknown_op"])
            usage_evs = [r for r in records if r["event"] == "cmd_usage"]
            self.assertEqual([r["ok"] for r in usage_evs], [True, False])
            self.assertEqual(usage_evs[1]["error"], "TimeoutError")


if __name__ == "__main__":
    unittest.main()
