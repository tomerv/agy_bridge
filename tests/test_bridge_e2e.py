"""End-to-end integration tests for the Antigravity Telegram Forum Bridge."""

from __future__ import annotations

import asyncio
import email.parser
import email.policy
import json
import os
import queue
import sys
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any
from urllib.parse import parse_qs

BRIDGE_DIR = Path(__file__).resolve().parent.parent
BIN_DIR = BRIDGE_DIR.parent / "bin"
if not (BIN_DIR / "agy-tg").exists():
    BIN_DIR = Path("/home/agy/.local/bin")
sys.path.insert(0, str(BRIDGE_DIR))

from agy_bridge.core.app import AgyBridge  # noqa: E402
from agy_bridge.core.config import DEFAULT_MODELS_CONFIG, BridgeConfig  # noqa: E402
from agy_bridge.core.store import SessionStore  # noqa: E402
from agy_bridge.telegram.helpers import clear_retry_cooldown  # noqa: E402


class MockTelegramServer:
    """Thread-safe local HTTP server mocking the Telegram Bot API for PTB."""

    def __init__(self) -> None:
        self.calls: list[dict[str, Any]] = []
        self.updates_queue: queue.Queue[dict[str, Any]] = queue.Queue()
        self.files: dict[str, tuple[str, bytes]] = {}
        self.fail_photo_with_400_names: set[str] = set()
        self.fail_html_once: bool = False
        self.fail_delete_message: bool = False
        self.fail_next_edit_retry_after: int | None = None
        self.deleted_message_ids: set[int] = set()
        self._msg_seq = 100
        self._lock = threading.Lock()
        parent = self

        class Handler(BaseHTTPRequestHandler):
            protocol_version = "HTTP/1.1"

            def log_message(self, fmt: str, *args: Any) -> None:
                return

            def _send_json(self, code: int, obj: dict[str, Any]) -> None:
                raw = json.dumps(obj).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                try:
                    self.wfile.write(raw)
                except BrokenPipeError:
                    pass

            def do_GET(self) -> None:
                if self.path.startswith("/file/bot"):
                    parts = self.path.split("/", 3)
                    rel = parts[3] if len(parts) > 3 else ""
                    for _, (fpath, data) in parent.files.items():
                        if fpath == rel:
                            self.send_response(200)
                            self.send_header("Content-Length", str(len(data)))
                            self.end_headers()
                            self.wfile.write(data)
                            return
                self._send_json(404, {"ok": False, "error_code": 404, "description": "Not Found"})

            def _parse_body(self, ctype: str, body: bytes) -> tuple[dict[str, Any], dict[str, tuple[str, bytes]]]:
                payload: dict[str, Any] = {}
                uploaded_files: dict[str, tuple[str, bytes]] = {}
                if "multipart/form-data" in ctype:
                    raw_msg = (
                        f"Content-Type: {ctype}\r\nMIME-Version: 1.0\r\n\r\n".encode("utf-8")
                        + body
                    )
                    parsed = email.parser.BytesParser(
                        policy=email.policy.default
                    ).parsebytes(raw_msg)
                    for part in parsed.iter_parts():
                        name = part.get_param("name", header="Content-Disposition")
                        filename = part.get_filename()
                        data = part.get_payload(decode=True) or b""
                        if filename:
                            uploaded_files[name] = (filename, data)
                        elif name:
                            text_val = data.decode("utf-8", errors="replace")
                            if name in ("message_thread_id", "chat_id", "from_chat_id", "message_id", "offset", "timeout"):
                                try:
                                    payload[name] = int(text_val)
                                    continue
                                except ValueError:
                                    pass
                            elif name in ("reply_markup", "allowed_updates", "commands", "message_ids"):
                                try:
                                    payload[name] = json.loads(text_val)
                                    continue
                                except json.JSONDecodeError:
                                    pass
                            payload[name] = text_val
                elif "application/x-www-form-urlencoded" in ctype:
                    qs = parse_qs(body.decode("utf-8", errors="replace"), keep_blank_values=True)
                    for k, vals in qs.items():
                        v = vals[0]
                        if k in ("message_thread_id", "chat_id", "from_chat_id", "message_id", "offset", "timeout"):
                            try:
                                payload[k] = int(v)
                                continue
                            except ValueError:
                                pass
                        elif k in ("reply_markup", "allowed_updates", "commands", "message_ids"):
                            try:
                                payload[k] = json.loads(v)
                                continue
                            except json.JSONDecodeError:
                                pass
                        payload[k] = v
                elif body:
                    payload = json.loads(body.decode("utf-8"))
                return payload, uploaded_files

            def do_POST(self) -> None:
                length = int(self.headers.get("Content-Length", "0"))
                body = self.rfile.read(length)
                ctype = self.headers.get("Content-Type", "")
                method = self.path.rsplit("/", 1)[-1].split("?", 1)[0]
                payload, uploaded_files = self._parse_body(ctype, body)

                if method == "getUpdates":
                    timeout = int(payload.get("timeout", 0))
                    offset = payload.get("offset")
                    with parent._lock:
                        parent.calls.append({"method": method, "payload": payload})
                    items: list[dict[str, Any]] = []
                    deadline = time.monotonic() + min(timeout, 0.2)
                    while True:
                        try:
                            upd = parent.updates_queue.get_nowait()
                            if offset is None or upd["update_id"] >= int(offset):
                                items.append(upd)
                        except queue.Empty:
                            if items or time.monotonic() >= deadline or timeout == 0:
                                break
                            time.sleep(0.02)
                    self._send_json(200, {"ok": True, "result": items})
                    return

                call_record: dict[str, Any] = {
                    "method": method,
                    "payload": payload,
                    "files": {k: (v[0], len(v[1])) for k, v in uploaded_files.items()},
                }
                with parent._lock:
                    parent.calls.append(call_record)

                if method == "getMe":
                    self._send_json(
                        200,
                        {"ok": True, "result": {"id": 999, "is_bot": True, "first_name": "TestAgy", "username": "test_agy_bot"}},
                    )
                elif method == "getFile":
                    fid = payload.get("file_id", "")
                    fpath, fdata = parent.files[fid]
                    self._send_json(
                        200,
                        {"ok": True, "result": {"file_id": fid, "file_unique_id": fid, "file_size": len(fdata), "file_path": fpath}},
                    )
                elif method == "sendMessage":
                    if parent.fail_html_once and payload.get("parse_mode") == "HTML":
                        parent.fail_html_once = False
                        self._send_json(400, {"ok": False, "error_code": 400, "description": "Bad Request: can't parse entities"})
                        return
                    with parent._lock:
                        parent._msg_seq += 1
                        mid = parent._msg_seq
                    call_record["message_id"] = mid
                    res_msg = {"message_id": mid, "date": int(time.time()), "chat": {"id": payload.get("chat_id"), "type": "supergroup"}, "text": payload.get("text")}
                    if "message_thread_id" in payload:
                        res_msg["message_thread_id"] = payload["message_thread_id"]
                    self._send_json(200, {"ok": True, "result": res_msg})
                elif method == "editMessageText":
                    if parent.fail_next_edit_retry_after is not None:
                        ra = int(parent.fail_next_edit_retry_after)
                        parent.fail_next_edit_retry_after = None
                        self._send_json(
                            429,
                            {
                                "ok": False,
                                "error_code": 429,
                                "description": f"Too Many Requests: retry after {ra}",
                                "parameters": {"retry_after": ra},
                            },
                        )
                        return
                    if parent.fail_html_once and payload.get("parse_mode") == "HTML":
                        parent.fail_html_once = False
                        self._send_json(400, {"ok": False, "error_code": 400, "description": "Bad Request: can't parse entities"})
                        return
                    self._send_json(
                        200,
                        {"ok": True, "result": {"message_id": payload.get("message_id"), "date": int(time.time()), "chat": {"id": payload.get("chat_id"), "type": "supergroup"}, "text": payload.get("text")}},
                    )
                elif method == "sendPhoto":
                    fname = uploaded_files.get("photo", ("", 0))[0]
                    if fname in parent.fail_photo_with_400_names:
                        self._send_json(400, {"ok": False, "error_code": 400, "description": "Bad Request: PHOTO_INVALID_DIMENSIONS"})
                        return
                    with parent._lock:
                        parent._msg_seq += 1
                        mid = parent._msg_seq
                    self._send_json(200, {"ok": True, "result": {"message_id": mid, "date": int(time.time()), "chat": {"id": payload.get("chat_id"), "type": "supergroup"}}})
                elif method in ("sendDocument", "sendAudio"):
                    with parent._lock:
                        parent._msg_seq += 1
                        mid = parent._msg_seq
                    self._send_json(200, {"ok": True, "result": {"message_id": mid, "date": int(time.time()), "chat": {"id": payload.get("chat_id"), "type": "supergroup"}}})
                elif method == "deleteMessage":
                    if parent.fail_delete_message:
                        self._send_json(400, {"ok": False, "error_code": 400, "description": "Bad Request: message can't be deleted"})
                    else:
                        self._send_json(200, {"ok": True, "result": True})
                elif method == "setMessageReaction":
                    mid = int(payload.get("message_id") or 0)
                    with parent._lock:
                        is_deleted = mid in parent.deleted_message_ids
                    if is_deleted:
                        self._send_json(
                            400,
                            {
                                "ok": False,
                                "error_code": 400,
                                "description": "Bad Request: message to react not found",
                            },
                        )
                    else:
                        self._send_json(200, {"ok": True, "result": True})
                elif method == "createForumTopic":
                    with parent._lock:
                        parent._msg_seq += 1
                        tid = parent._msg_seq
                    self._send_json(
                        200,
                        {
                            "ok": True,
                            "result": {
                                "message_thread_id": tid,
                                "name": payload.get("name", ""),
                                "icon_color": int(payload.get("icon_color") or 7322096),
                            },
                        },
                    )
                elif method == "copyMessages":
                    raw_ids = payload.get("message_ids") or []
                    out: list[dict[str, int]] = []
                    with parent._lock:
                        for _ in raw_ids:
                            parent._msg_seq += 1
                            out.append({"message_id": parent._msg_seq})
                    self._send_json(200, {"ok": True, "result": out})
                elif method == "deleteMessages":
                    self._send_json(200, {"ok": True, "result": True})
                else:
                    self._send_json(200, {"ok": True, "result": True})

        self.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.base_url = f"http://127.0.0.1:{self.server.server_address[1]}"
        self._thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self._thread.start()

    def alloc_message_id(self) -> int:
        with self._lock:
            self._msg_seq += 1
            return self._msg_seq

    def close(self) -> None:
        self.server.shutdown()
        self.server.server_close()

    def push_update(self, update: dict[str, Any]) -> None:
        self.updates_queue.put(update)

    def calls_for(self, method: str) -> list[dict[str, Any]]:
        with self._lock:
            return [c for c in self.calls if c["method"] == method]

    def clear_calls(self) -> None:
        with self._lock:
            self.calls.clear()


_FAKE_AGY_SCRIPT = """#!/usr/bin/env python3
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path

args = sys.argv[1:]
if args == ["--version"]:
    print("1.5.99")
    sys.exit(0)
if args[:1] == ["update"]:
    print("✓ You are already on the latest version.")
    sys.exit(0)
if args and args[0] == "models":
    print("gemini-4-neon-high             Gemini 4 Neon (High)")
    print("gemini-4-hydrogen-high         Gemini 4 Hydrogen (High)")
    print("gemini-pro-orchestrator-neon   Orchestrator (Neon)")
    print("claude-opus-5-5-high           Claude Opus 5.5 (High)")
    print("claude-sonnet-5-5-medium       Claude Sonnet 5.5 (Medium)")
    sys.exit(0)

if args and args[0] == "acp":
    import threading
    write_lock = threading.Lock()
    acp_sessions = {}
    cancel_events = {}
    sess_seq = [0]

    def acp_send(obj):
        with write_lock:
            print(json.dumps(obj), flush=True)

    def handle_acp_prompt(req_id, params):
        sid = params["sessionId"]
        prompt_text = "".join(p.get("text", "") for p in params.get("prompt", []) if isinstance(p, dict))
        cwd_p = Path(acp_sessions[sid]["cwd"])
        ev = cancel_events.setdefault(sid, threading.Event())
        with (cwd_p / "agy_acp_invocations.jsonl").open("a", encoding="utf-8") as fh:
            fh.write(json.dumps({"sid": sid, "model": acp_sessions[sid]["model"], "prompt": prompt_text}) + "\\n")

        if prompt_text == "ASK_SINGLE":
            qs = [{"question": "Pick a fruit?", "options": ["(Recommended) Apple", "Banana"], "is_multi_select": False}]
            acp_send({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "tool_call", "toolCallId": "aq-s", "name": "ask_question", "status": "in_progress", "args": {"questions": qs}}
            }})
            acp_send({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "\\nPick a fruit?\\n- [1] (Recommended) Apple\\n- [2] Banana\\n"}}
            }})
            acp_sessions[sid]["pending_kind"] = "single"
            acp_send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}})
            return

        if prompt_text == "ASK_MULTI":
            qs = [{"question": "Select tags?", "options": ["Alpha", "Beta", "Gamma"], "is_multi_select": True}]
            acp_send({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "tool_call", "toolCallId": "aq-m", "name": "ask_question", "status": "pending", "args": {"questions": qs}}
            }})
            acp_sessions[sid]["pending_kind"] = "multi"
            acp_send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}})
            return

        if prompt_text == "ASK_OTHER":
            qs = [{"question": "Proceed?", "options": ["Yes", "No"], "is_multi_select": False}]
            acp_send({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "tool_call", "toolCallId": "aq-o", "name": "ask_question", "status": "in_progress", "args": {"questions": qs}}
            }})
            acp_sessions[sid]["pending_kind"] = "single"
            acp_send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}})
            return

        if prompt_text == "MARKDOWN_SHOWCASE":
            reply = "\\n".join([
                "**Section Title** with `` `MEMORY.md` ``",
                "Text with **bold**, __bold2__, *italic*, _under_, ***both***, ~~strike~~, ||spoiler||, snake_case_var, and `inline_code`.",
                "- Bullet 1",
                "  - Nested bullet",
                "+ Plus bullet",
                "1. Ordered item",
                "- [x] Task done",
                "- [ ] Task open",
                "> Blockquote with **bold** and `README.md`",
                "Links: [Example](https://example.com?a=1&b=2), bare https://example.com/a_b_c, [f](file:///tmp/x.txt), [rel](./notes.md)",
                "# Unconverted Heading",
                "---",
                "| A | B |",
                "| --- | --- |",
                "```python",
                "def greet(name):",
                "    return name < 'z'",
                "```",
            ])
            acp_send({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}}
            }})
            acp_send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}})
            return

        if prompt_text == "SLEEP_ACP":
            acp_send({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "tool_call", "toolCallId": "slp", "name": "run_command", "status": "in_progress", "args": {"toolSummary": "Working in ACP"}}
            }})
            ev.wait(timeout=10.0)
            acp_send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "cancelled"}})
            return

        pkind = acp_sessions[sid].pop("pending_kind", None)
        if pkind == "single":
            reply = f"Got choice: {prompt_text}"
        elif pkind == "multi":
            reply = f"Got multi: {prompt_text}"
        else:
            reply = f"ACP Ack: {prompt_text}"
        acp_send({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": sid,
            "update": {"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": reply}}
        }})
        acp_send({"jsonrpc": "2.0", "id": req_id, "result": {"stopReason": "end_turn"}})

    for raw in sys.stdin:
        line = raw.strip()
        if not line:
            continue
        msg = json.loads(line)
        m = msg.get("method")
        rid = msg.get("id")
        p = msg.get("params") or {}
        if m == "initialize":
            acp_send({"jsonrpc": "2.0", "id": rid, "result": {"protocolVersion": 1, "agentInfo": {"name": "Fake ACP", "version": "1.5.99"}}})
        elif m == "session/new":
            sess_seq[0] += 1
            cdir = p.get("cwd", "")
            sid = f"acp-{Path(cdir).name}-{sess_seq[0]}"
            acp_sessions[sid] = {"cwd": cdir, "model": "gemini-pro-orchestrator-neon"}
            def _finish_new(r=rid, s=sid, cd=cdir):
                if cd and (Path(cd) / "slow_start.flag").exists():
                    time.sleep(0.35)
                acp_send({"jsonrpc": "2.0", "id": r, "result": {"sessionId": s, "models": {"currentModelId": "gemini-pro-orchestrator-neon"}}})
            if cdir and (Path(cdir) / "slow_start.flag").exists():
                threading.Thread(target=_finish_new, daemon=True).start()
            else:
                _finish_new()
        elif m == "session/resume":
            sid = p.get("sessionId", "")
            acp_sessions[sid] = {"cwd": p.get("cwd", ""), "model": "gemini-pro-orchestrator-neon"}
            acp_send({"jsonrpc": "2.0", "id": rid, "result": {"sessionId": sid, "models": {"currentModelId": "gemini-pro-orchestrator-neon"}}})
        elif m == "session/set_model":
            if p["sessionId"] in acp_sessions:
                acp_sessions[p["sessionId"]]["model"] = p["modelId"]
            acp_send({"jsonrpc": "2.0", "id": rid, "result": {}})
        elif m == "session/close":
            sid = p.get("sessionId")
            info = acp_sessions.pop(sid, None) or {}
            with (Path(info.get("cwd") or Path.cwd()) / "acp_closes.log").open("a", encoding="utf-8") as fh:
                fh.write(str(sid) + "\\n")
            acp_send({"jsonrpc": "2.0", "id": rid, "result": {}})
        elif m == "session/cancel":
            if p.get("sessionId") in cancel_events:
                cancel_events[p["sessionId"]].set()
        elif m == "session/prompt":
            sid = p["sessionId"]
            ev = cancel_events.setdefault(sid, threading.Event())
            ev.clear()
            threading.Thread(target=handle_acp_prompt, args=(rid, p), daemon=True).start()
    sys.exit(0)

prompt = ""
conv_id = None
model_arg = None
settings_arg = None
out_fmt = "stream-json"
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
    elif args[i] == "--output-format" and i + 1 < len(args):
        out_fmt = args[i + 1]
        i += 2
    else:
        i += 1

def emit(obj):
    print(json.dumps(obj), flush=True)

if prompt.strip() == "/usage":
    gem_5h = float(os.environ.get("TEST_GEMINI_5H", "0.90"))
    gem_5h_reset = "2026-11-24T23:55:00Z"
    gem_wk = float(os.environ.get("TEST_GEMINI_WEEKLY", "0.85"))
    q0_flag = Path.cwd() / "quota_0.flag"
    if q0_flag.exists():
        try:
            q0_deadline = float(q0_flag.read_text(encoding="utf-8").strip())
        except ValueError:
            q0_deadline = 0.0
        if time.time() < q0_deadline:
            gem_5h = 0.0
            from datetime import datetime, timezone
            gem_5h_reset = datetime.fromtimestamp(q0_deadline, tz=timezone.utc).isoformat()
        else:
            q0_flag.unlink(missing_ok=True)
    data = {
        "description": "Test usage",
        "groups": [
            {
                "name": "Gemini Models",
                "buckets": [
                    {"id": "gemini-weekly", "window": "weekly", "remaining_fraction": gem_wk, "reset_time": "2026-11-30T20:00:00Z"},
                    {"id": "gemini-5h", "window": "5h", "remaining_fraction": gem_5h, "reset_time": gem_5h_reset},
                ],
            },
            {
                "name": "Claude and GPT models",
                "buckets": [
                    {"id": "3p-weekly", "window": "weekly", "remaining_fraction": 1.0, "reset_time": "2026-12-01T20:00:00Z"},
                    {"id": "3p-5h", "window": "5h", "remaining_fraction": 1.0, "reset_time": "2026-11-25T00:00:00Z"},
                ],
            },
        ],
    }
    if out_fmt == "json":
        emit({"conversation_id": "", "status": "SUCCESS", "command": {"name": "usage", "data": data}})
    else:
        emit({"event": "command_result", "command": {"name": "usage", "data": data}})
        emit({"event": "result", "result": {"conversation_id": "", "status": "SUCCESS", "command": {"name": "usage", "data": data}}})
    sys.exit(0)

cwd = Path.cwd()
with (cwd / "agy_invocations.jsonl").open("a", encoding="utf-8") as fh:
    fh.write(json.dumps({
        "prompt": prompt,
        "conv_in": conv_id,
        "model": model_arg,
        "settings": json.loads(settings_arg) if settings_arg else None,
        "has_tg_token": "TELEGRAM_BOT_TOKEN" in os.environ,
    }) + "\\n")

assigned_conv = conv_id or f"conv-{cwd.name}"
emit({"event": "init", "conversation_id": assigned_conv, "init": {"mode": "always-proceed"}})

if "SLEEP_SIGINT" in prompt and "Updated message:" not in prompt:
    if "PRE_STEER_FILE" in prompt:
        (cwd / "outbox" / "pre_steer.pdf").write_bytes(b"%PDF-1.4 pre")
    stopped = [False]
    signal.signal(signal.SIGINT, lambda s, f: stopped.__setitem__(0, True))
    emit({"event": "step_update", "step_update": {"step_type": "tool", "tool_name": "run_command", "state": "ACTIVE", "tool_info": {"parameters": {"toolSummary": "Long task"}}}})
    deadline = time.monotonic() + 15.0
    while not stopped[0] and time.monotonic() < deadline:
        time.sleep(0.05)
    if stopped[0]:
        emit({"event": "result", "result": {"status": "CANCELLED"}})
        sys.exit(130)

if "PARALLEL_BARRIER:" in prompt:
    barrier_dir = Path(prompt.split("PARALLEL_BARRIER:", 1)[1].split()[0])
    (barrier_dir / f"{cwd.name}.ready").write_text("1", encoding="utf-8")
    deadline = time.monotonic() + 5.0
    while time.monotonic() < deadline:
        if len(list(barrier_dir.glob("*.ready"))) >= 2:
            break
        time.sleep(0.02)
    both = len(list(barrier_dir.glob("*.ready"))) >= 2
    emit({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": f"parallel={both}"}})
    emit({"event": "result", "result": {"status": "SUCCESS"}})
    sys.exit(0)

if "EMIT_ARTIFACTS" in prompt:
    out = cwd / "outbox"
    (out / "chart.png").write_bytes(b"PNGDATA" * 10)
    (out / "bad_dim.png").write_bytes(b"BADPNG" * 10)
    (out / "report.pdf").write_bytes(b"%PDF-1.4 test")
    (out / "ignored_empty.txt").write_bytes(b"")
    (out / ".hidden.png").write_bytes(b"secret")
    already = out / "early.png"
    already.write_bytes(b"EARLYPNG" * 10)
    subprocess.run([os.environ["TEST_TG_CLI_BIN"], "send", "Mid-turn alert", "--file", str(already)], check=True)
    emit({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "Artifacts ready."}})
    emit({"event": "result", "result": {"status": "SUCCESS"}})
    sys.exit(0)

if "BIG_RESPONSE" in prompt:
    emit({"event": "step_update", "step_update": {"step_type": "tool", "tool_name": "read_file", "state": "ACTIVE", "tool_info": {"parameters": {"Path": "/tmp/a"}}}})
    emit({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "Preamble before tool"}})
    emit({"event": "step_update", "step_update": {"step_type": "tool", "tool_name": "run_command", "state": "DONE", "tool_info": {"parameters": {"toolSummary": "Analyze"}}}})
    big = ("Paragraph line with **bold** and `code` and <tag>.\\n\\n") * 220
    emit({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": big}})
    emit({"event": "result", "result": {"status": "SUCCESS"}})
    sys.exit(0)

if prompt.startswith("/compact"):
    if (cwd / "slow_compact.flag").exists():
        (cwd / "slow_compact.flag").unlink()
        time.sleep(0.35)
    emit({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "Compacted checkpoint created."}})
    emit({"event": "result", "result": {"status": "SUCCESS"}})
    sys.exit(0)

if "QUOTA_HIT" in prompt and (cwd / "quota_hit.flag").exists():
    (cwd / "quota_hit.flag").unlink()
    emit({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": "⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 1s."}})
    emit({"event": "result", "result": {"status": "SUCCESS"}})
    sys.exit(0)

emit({"event": "step_update", "step_update": {"step_type": "tool", "tool_name": "read_file", "state": "ACTIVE", "tool_info": {"parameters": {"Path": "MEMORY.md"}}}})
emit({"event": "step_update", "step_update": {"step_type": "agent_response", "text_delta": f"Ack: {prompt} (conv={assigned_conv})"}})
emit({"event": "result", "result": {"status": "SUCCESS"}})
"""


class BridgeEndToEndTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name)
        self.tg_mock = MockTelegramServer()
        self.fake_agy = self.root / "fake-agy"
        self.fake_agy.write_text(_FAKE_AGY_SCRIPT, encoding="utf-8")
        self.fake_agy.chmod(0o755)
        self.cli_bin = BIN_DIR / "agy-tg"
        os.environ["TEST_TG_CLI_BIN"] = str(self.cli_bin)
        os.environ["TEST_GEMINI_5H"] = "0.90"
        os.environ["TEST_GEMINI_WEEKLY"] = "0.85"

        self.fake_sudo = self.root / "fake-sudo"
        self.fake_sudo.write_text("#!/usr/bin/env bash\necho 'sudo: a password is required' >&2\nexit 1\n", encoding="utf-8")
        self.fake_sudo.chmod(0o755)

        self.fake_systemctl = self.root / "fake-systemctl"
        self.fake_systemctl.write_text("#!/usr/bin/env bash\nexit 0\n", encoding="utf-8")
        self.fake_systemctl.chmod(0o755)

        self.sock_path = self.root / "run" / "bridge.sock"
        self.db_path = self.root / "state" / "sessions.db"
        self.ws_dir = self.root / "workspaces"
        self.uid_seq = 1

    async def asyncTearDown(self) -> None:
        clear_retry_cooldown()
        for k in ("TEST_TG_CLI_BIN", "TEST_GEMINI_5H", "TEST_GEMINI_WEEKLY"):
            os.environ.pop(k, None)
        self.tg_mock.close()
        self.tmp.cleanup()

    def _make_config(
        self,
        threshold: float = 20.0,
        mid_turn_mode: str = "send-immediately",
        use_acp: bool = False,
        message_burst_delay: float = 0.0,
    ) -> BridgeConfig:
        return BridgeConfig(
            bot_token="12345:TEST_SECRET_TOKEN",
            allowed_user_id=11111,
            allowed_chat_id=-10022222,
            workspaces_dir=self.ws_dir,
            db_path=self.db_path,
            sock_path=self.sock_path,
            agy_bin=str(self.fake_agy),
            agy_extra_args=["--dangerously-skip-permissions"],
            api_base=self.tg_mock.base_url,
            poll_timeout=1,
            media_group_delay=0.15,
            status_throttle=0.05,
            sudo_bin=str(self.fake_sudo),
            systemctl_bin=str(self.fake_systemctl),
            mid_turn_mode=mid_turn_mode,
            low_quota_threshold_percent=threshold,
            primary_group_name=DEFAULT_MODELS_CONFIG["primary_group_name"],
            default_preset=DEFAULT_MODELS_CONFIG["default_preset"],
            fallback_preset=DEFAULT_MODELS_CONFIG["fallback_preset"],
            model_presets=dict(DEFAULT_MODELS_CONFIG["presets"]),
            use_acp=use_acp,
            message_burst_delay=message_burst_delay,
        )

    def _next_update_id(self) -> int:
        uid = self.uid_seq
        self.uid_seq += 1
        return uid

    def _msg(
        self,
        text: str | None = None,
        thread_id: int | None = None,
        user_id: int = 11111,
        chat_id: int = -10022222,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        m: dict[str, Any] = {
            "message_id": self.tg_mock.alloc_message_id(),
            "date": int(time.time()),
            "from": {"id": user_id, "is_bot": False, "first_name": "User"},
            "chat": {"id": chat_id, "type": "supergroup", "is_forum": True},
        }
        if thread_id is not None:
            m["message_thread_id"] = thread_id
        if text is not None:
            m["text"] = text
            if text.startswith("/"):
                m["entities"] = [{"offset": 0, "length": len(text.split()[0]), "type": "bot_command"}]
        if extra:
            m.update(extra)
        return {"update_id": self._next_update_id(), "message": m}

    async def _wait_until(self, pred, timeout: float = 8.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if pred():
                return
            await asyncio.sleep(0.03)
        raise AssertionError("Timed out waiting for condition")

    async def test_security_general_routing_usage_and_model_selection(self) -> None:
        bridge = AgyBridge(self._make_config(threshold=20.0))
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            self.tg_mock.push_update(self._msg("bad user", user_id=99999))
            self.tg_mock.push_update(self._msg("bad chat", chat_id=-100999))
            self.tg_mock.push_update({"update_id": self._next_update_id(), "edited_message": {"message_id": 1, "date": 1, "chat": {"id": -10022222, "type": "supergroup"}}})

            self.tg_mock.push_update(self._msg("hello general none", thread_id=None))
            await self._wait_until(
                lambda: any("conv-general" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
                and len(self.tg_mock.calls_for("deleteMessage")) >= 1
            )
            for c in self.tg_mock.calls_for("sendMessage") + self.tg_mock.calls_for("editMessageText"):
                self.assertNotIn("message_thread_id", c["payload"])

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("second general one", thread_id=1))
            await self._wait_until(
                lambda: any("second general one" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            invocations = [
                json.loads(line)
                for line in (self.ws_dir / "general" / "agy_invocations.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(invocations[1]["conv_in"], "conv-general")
            self.assertFalse(invocations[0]["has_tg_token"])
            self.assertEqual(
                invocations[0]["settings"],
                {"orchestrator": {"planner": "Gemini Neon (Medium)", "executor": "Gemini Helium (Medium)"}},
            )

            # /usage sends immediate status placeholder and edits it in place (omits auto-selection footer)
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/usage", thread_id=1))
            await self._wait_until(
                lambda: any(
                    "Gemini Models" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
            )
            placeholder_msgs = [
                c
                for c in self.tg_mock.calls_for("sendMessage")
                if c["payload"].get("text") == "⏳ Checking usage..."
            ]
            self.assertEqual(len(placeholder_msgs), 1)
            usage_edit = [
                c
                for c in self.tg_mock.calls_for("editMessageText")
                if "Gemini Models" in str(c["payload"].get("text", ""))
            ][0]
            self.assertEqual(
                usage_edit["payload"].get("message_id"),
                placeholder_msgs[0]["message_id"],
            )

            # /usage raw returns unparsed JSON inside a pre/code block in place
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/usage raw", thread_id=1))
            await self._wait_until(
                lambda: any(
                    "remaining_fraction" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
            )
            raw_placeholders = [
                c
                for c in self.tg_mock.calls_for("sendMessage")
                if c["payload"].get("text") == "⏳ Checking usage..."
            ]
            self.assertEqual(len(raw_placeholders), 1)
            raw_edit = [
                c
                for c in self.tg_mock.calls_for("editMessageText")
                if "remaining_fraction" in str(c["payload"].get("text", ""))
            ][0]
            self.assertEqual(
                raw_edit["payload"].get("message_id"),
                raw_placeholders[0]["message_id"],
            )
            self.assertIn(
                '<pre><code class="language-json">',
                str(raw_edit["payload"].get("text", "")),
            )

            # New topic 42 healthy quota -> Neon Medium + Helium Medium; shared AGENTS.md symlinked
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                self._msg(None, thread_id=42, extra={"forum_topic_created": {"name": "Coding", "icon_color": 7322096}})
            )
            await self._wait_until(
                lambda: any("Orchestrator: Neon Medium + Helium Medium" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            self.assertTrue((self.ws_dir / "topic_42" / "AGENTS.md").is_symlink())

            # Low Gemini 5h quota -> topic 55 auto-picks Opus 5.5 High + Sonnet 5.5 Medium
            os.environ["TEST_GEMINI_5H"] = "0.15"
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                self._msg(None, thread_id=55, extra={"forum_topic_created": {"name": "FallbackTopic", "icon_color": 7322096}})
            )
            await self._wait_until(
                lambda: any("Orchestrator: Opus 5.5 High + Sonnet 5.5 Medium" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            self.tg_mock.push_update(self._msg("run fallback", thread_id=55))
            await self._wait_until(
                lambda: any("run fallback" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            inv55 = json.loads((self.ws_dir / "topic_55" / "agy_invocations.jsonl").read_text(encoding="utf-8").splitlines()[0])
            self.assertEqual(
                inv55["settings"],
                {"orchestrator": {"planner": "Claude Opus 5.5 (High)", "executor": "Claude Sonnet 5.5 (Medium)"}},
            )

            # /model custom pair & inline callback
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/model claude-opus-5-5-high + gemini-4-hydrogen-high", thread_id=42))
            await self._wait_until(
                lambda: any("Orchestrator: Claude Opus 5.5 (High) + Gemini 4 Hydrogen (High)" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/model", thread_id=42))
            await self._wait_until(
                lambda: any("Topic Model:" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            model_msg = [c for c in self.tg_mock.calls_for("sendMessage") if "Topic Model:" in str(c["payload"].get("text", ""))][0]
            cb_data = model_msg["payload"]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "callback_query": {
                        "id": "cb_model",
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "message": {"message_id": self.tg_mock._msg_seq, "date": int(time.time()), "chat": {"id": -10022222, "type": "supergroup"}},
                        "data": cb_data,
                        "chat_instance": "1",
                    },
                }
            )
            await self._wait_until(lambda: len(self.tg_mock.calls_for("answerCallbackQuery")) >= 1)

            # /compact, /new, /reboot
            self.tg_mock.push_update(self._msg("hello 42", thread_id=42))
            await self._wait_until(
                lambda: any("conv-topic_42" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/compact@test_agy_bot focus", thread_id=42))
            await self._wait_until(
                lambda: any("Compacted checkpoint created." in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            self.tg_mock.push_update(self._msg("/new", thread_id=42))
            await self._wait_until(lambda: bridge.store.get_topic(42)["conversation_id"] is None)

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/reboot", thread_id=42))
            await self._wait_until(
                lambda: any("/etc/sudoers.d/agy-reboot" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            self.assertIsNone(bridge.store.get_meta("pending_startup_notice"))
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_parallel_topics_stop_chunking_outbox_and_agy_tg(self) -> None:
        barrier_dir = self.root / "barrier"
        barrier_dir.mkdir()
        self.tg_mock.fail_photo_with_400_names.add("bad_dim.png")

        bridge = AgyBridge(self._make_config())
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            self.tg_mock.push_update(self._msg(f"PARALLEL_BARRIER:{barrier_dir}", thread_id=42))
            self.tg_mock.push_update(self._msg(f"PARALLEL_BARRIER:{barrier_dir}", thread_id=87))
            await self._wait_until(
                lambda: sum(1 for c in self.tg_mock.calls_for("sendMessage") if "parallel=True" in str(c["payload"].get("text", ""))) == 2
            )

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("EMIT_ARTIFACTS", thread_id=42))
            await self._wait_until(
                lambda: any("Artifacts ready." in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            await self._wait_until(lambda: len(self.tg_mock.calls_for("sendDocument")) >= 2)
            photo_names = [c["files"]["photo"][0] for c in self.tg_mock.calls_for("sendPhoto") if "photo" in c.get("files", {})]
            doc_names = [c["files"]["document"][0] for c in self.tg_mock.calls_for("sendDocument") if "document" in c.get("files", {})]
            self.assertEqual(photo_names.count("early.png"), 1)
            self.assertIn("chart.png", photo_names)
            self.assertIn("bad_dim.png", doc_names)
            self.assertIn("report.pdf", doc_names)

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/files", thread_id=42))
            await self._wait_until(
                lambda: any("Recent files in outbox/" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            files_msg = [c for c in self.tg_mock.calls_for("sendMessage") if "Recent files in outbox/" in str(c["payload"].get("text", ""))][0]
            cb_data = files_msg["payload"]["reply_markup"]["inline_keyboard"][0][0]["callback_data"]
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "callback_query": {
                        "id": "cb1",
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "message": {"message_id": 998, "date": int(time.time()), "chat": {"id": -10022222, "type": "supergroup"}},
                        "data": cb_data,
                        "chat_instance": "1",
                    },
                }
            )
            await self._wait_until(lambda: len(self.tg_mock.calls_for("answerCallbackQuery")) == 1)

            self.tg_mock.fail_html_once = True
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("BIG_RESPONSE", thread_id=42))
            await self._wait_until(
                lambda: len([c for c in self.tg_mock.calls_for("sendMessage") if "Paragraph line" in str(c["payload"].get("text", ""))]) >= 3
            )
            self.assertTrue(
                any(
                    "Preamble before tool" in str(c["payload"].get("text", ""))
                    and str(c["payload"].get("disable_notification", "")).lower() == "true"
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            self.tg_mock.files["f1"] = ("photos/img1.jpg", b"JPG1")
            self.tg_mock.files["f2"] = ("docs/spec.txt", b"SPEC2")
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                self._msg(None, thread_id=87, extra={"caption": "Analyze album", "media_group_id": "grp1", "photo": [{"file_id": "f1", "file_unique_id": "u1", "width": 10, "height": 10, "file_size": 4}]})
            )
            self.tg_mock.push_update(
                self._msg(None, thread_id=87, extra={"media_group_id": "grp1", "document": {"file_id": "f2", "file_unique_id": "u2", "file_name": "../../spec.txt"}})
            )
            await self._wait_until(
                lambda: any("inbox/spec.txt" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )

            # /status while busy + /stop all (with queued /new)
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("SLEEP_SIGINT", thread_id=42))
            await self._wait_until(lambda: 42 in bridge.topics and bridge.topics[42].active_run is not None)
            self.tg_mock.push_update(self._msg("/new", thread_id=42))
            self.tg_mock.push_update(self._msg("/status", thread_id=42))
            await self._wait_until(
                lambda: any("🟡 Busy (" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            _, active_res, _ = await self._run_cli_json("active-turns")
            assert active_res is not None
            self.assertTrue(active_res["ok"])
            self.assertEqual(active_res["count"], 1)
            self.assertEqual(active_res["active_turns"][0]["thread_id"], 42)
            self.assertTrue(active_res["active_turns"][0]["busy"])
            self.assertEqual(active_res["active_turns"][0]["queued_count"], 1)
            self.assertIn("SLEEP_SIGINT", active_res["active_turns"][0]["prompt_preview"])

            _, active_87, _ = await self._run_cli_json("active-turns", "-t", "87")
            assert active_87 is not None
            self.assertEqual(active_87["count"], 0)
            self.assertEqual(active_87["active_turns"], [])

            _, topics_active, _ = await self._run_cli_json("topics", "--active")
            assert topics_active is not None
            self.assertEqual(topics_active["count"], 1)
            self.assertEqual(topics_active["active_count"], 1)
            self.assertEqual([t["thread_id"] for t in topics_active["topics"]], [42])
            self.assertTrue(topics_active["topics"][0]["active"])

            self.tg_mock.push_update(self._msg("/stop all", thread_id=42))
            await self._wait_until(
                lambda: any("Stopped." in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            self.assertEqual(bridge.topics[42].queue.qsize(), 0)
            _, active_after, _ = await self._run_cli_json("active-turns")
            assert active_after is not None
            self.assertEqual(active_after["count"], 0)
            self.assertEqual(active_after["active_turns"], [])

            self.tg_mock.clear_calls()
            proc = await asyncio.create_subprocess_exec(
                str(self.cli_bin),
                "send",
                "Cron alert from topic 87",
                "--socket",
                str(self.sock_path),
                cwd=str(self.ws_dir / "topic_87"),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            _, err = await proc.communicate()
            self.assertEqual(proc.returncode, 0, err.decode())
            self.assertTrue(
                any(
                    c["payload"].get("message_thread_id") == 87
                    and "Cron alert from topic 87" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            self.tg_mock.clear_calls()
            create_proc = await asyncio.create_subprocess_exec(
                str(self.cli_bin),
                "create-topic",
                "Music Album",
                "--socket",
                str(self.sock_path),
                cwd=str(self.ws_dir),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            create_out, create_err = await create_proc.communicate()
            self.assertEqual(create_proc.returncode, 0, create_err.decode())
            created = json.loads(create_out.decode("utf-8"))
            self.assertTrue(created.get("ok"))
            self.assertEqual(created.get("name"), "Music Album")
            created_tid = created.get("thread_id")
            self.assertIsInstance(created_tid, int)
            self.assertTrue(
                any(
                    c["payload"].get("name") == "Music Album"
                    for c in self.tg_mock.calls_for("createForumTopic")
                )
            )
            topic_row = bridge.store.get_topic(created_tid)
            self.assertIsNotNone(topic_row)
            assert topic_row is not None
            self.assertEqual(topic_row["label"], "Music Album")
            self.assertTrue((self.ws_dir / f"topic_{created_tid}").is_dir())

            msg_proc = await asyncio.create_subprocess_exec(
                str(self.cli_bin),
                "send",
                "-t",
                "Music Album",
                "Hello playlist",
                "--socket",
                str(self.sock_path),
                cwd=str(self.ws_dir),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            _, msg_err = await msg_proc.communicate()
            self.assertEqual(msg_proc.returncode, 0, msg_err.decode())
            self.assertTrue(
                any(
                    c["payload"].get("message_thread_id") == created_tid
                    and "Hello playlist" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            stdin_proc = await asyncio.create_subprocess_exec(
                str(self.cli_bin),
                "send",
                "-t",
                "Music Album",
                "-",
                "--socket",
                str(self.sock_path),
                cwd=str(self.ws_dir),
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            _, stdin_err = await stdin_proc.communicate(input=b"From stdin\n")
            self.assertEqual(stdin_proc.returncode, 0, stdin_err.decode())
            self.assertTrue(
                any(
                    c["payload"].get("message_thread_id") == created_tid
                    and "From stdin" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            self.tg_mock.clear_calls()
            copy_proc = await asyncio.create_subprocess_exec(
                str(self.cli_bin),
                "copy-messages",
                "201-203",
                "-t",
                "Music Album",
                "--silent",
                "--socket",
                str(self.sock_path),
                cwd=str(self.ws_dir),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            copy_out, copy_err = await copy_proc.communicate()
            self.assertEqual(copy_proc.returncode, 0, copy_err.decode())
            copied_res = json.loads(copy_out.decode("utf-8"))
            self.assertTrue(copied_res.get("ok"))
            self.assertEqual(copied_res.get("thread_id"), created_tid)
            self.assertEqual(len(copied_res.get("message_ids") or []), 3)
            self.assertTrue(
                any(
                    c["payload"].get("message_ids") == [201, 202, 203]
                    and c["payload"].get("message_thread_id") == created_tid
                    and c["payload"].get("from_chat_id") == -10022222
                    for c in self.tg_mock.calls_for("copyMessages")
                )
            )

            del_proc = await asyncio.create_subprocess_exec(
                str(self.cli_bin),
                "delete-messages",
                "201-203",
                "--socket",
                str(self.sock_path),
                cwd=str(self.ws_dir),
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            del_out, del_err = await del_proc.communicate()
            self.assertEqual(del_proc.returncode, 0, del_err.decode())
            del_res = json.loads(del_out.decode("utf-8"))
            self.assertTrue(del_res.get("ok"))
            self.assertEqual(del_res.get("deleted"), 3)
            self.assertTrue(
                any(
                    c["payload"].get("message_ids") == [201, 202, 203]
                    for c in self.tg_mock.calls_for("deleteMessages")
                )
            )
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_restart_commits_offset_and_sends_startup_notice(self) -> None:
        bridge1 = AgyBridge(self._make_config())
        task1 = asyncio.create_task(bridge1.start())
        restart_uid = None
        try:
            await self._wait_until(lambda: self.sock_path.exists())
            upd = self._msg("/restart", thread_id=42)
            restart_uid = upd["update_id"]
            self.tg_mock.push_update(upd)
            await task1
        finally:
            await bridge1.stop()

        check_store = SessionStore(self.db_path)
        try:
            self.assertEqual(int(check_store.get_meta("last_update_id") or "0"), restart_uid)
        finally:
            check_store.close()
        self.tg_mock.clear_calls()

        bridge2 = AgyBridge(self._make_config())
        task2 = asyncio.create_task(bridge2.start())
        try:
            await self._wait_until(
                lambda: any("Bridge restarted and reconnected." in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
            await asyncio.sleep(0.2)
            self.assertFalse(
                any("restarting <code>agy-bridge.service</code>" in str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            )
        finally:
            await bridge2.stop()
            task2.cancel()
            try:
                await task2
            except asyncio.CancelledError:
                pass

    async def test_idle_restart_via_cli_and_command_ignores_quota_hold_and_notifies_triggers(self) -> None:
        bridge1 = AgyBridge(self._make_config())
        # Seed a quota-held topic with queued messages — must NOT block idle restart.
        bridge1._ensure_topic_provisioned(99, label="QuotaHeld")
        bridge1.store.upsert_quota_hold(
            99,
            kind="prompt",
            prompt="held prompt",
            steered=False,
            had_work=False,
            outbox_snap=None,
            quota_group="Gemini Models",
            reset_at=time.time() + 3600.0,
            auto_resume=True,
            retry_count=0,
            notice_msg_id=None,
            reason_text="Quota reached",
        )
        bridge1.store.set_topic_queue(99, [{"kind": "prompt", "text": "waiting on quota"}])

        task1 = asyncio.create_task(bridge1.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            # Start an active turn on topic 42.
            self.tg_mock.push_update(self._msg("SLEEP_SIGINT", thread_id=42))
            await self._wait_until(lambda: 42 in bridge1.topics and bridge1.topics[42].active_run is not None)

            # Request restart-when-idle from CLI (-t 42) and Telegram (/restart idle on 77).
            _, cli_res, _ = await self._run_cli_json("restart", "--when-idle", "-t", "42", "--skip-update")
            assert cli_res is not None
            self.assertTrue(cli_res["ok"])
            self.assertTrue(cli_res["pending"])
            self.assertEqual(cli_res["notify_thread_ids"], [42])
            self.assertEqual(cli_res["blockers"]["queued_items"], 0)
            self.assertEqual(cli_res["blockers"]["active_turns"], 1)
            self.assertEqual(cli_res["blockers"]["in_flight_ops"], 0)

            self.tg_mock.push_update(self._msg("/restart idle", thread_id=77))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 77
                    and "already pending" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            self.tg_mock.push_update(self._msg("/status", thread_id=77))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 77
                    and "pending when quiet" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            # New turn on topic 77 is accepted while restart is pending, delaying restart.
            self.assertFalse(task1.done())
            self.tg_mock.push_update(self._msg("Quick follow-up", thread_id=77))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 77
                    and "Ack: Quick follow-up" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            await asyncio.sleep(0.25)
            self.assertFalse(task1.done())

            # Stop topic 42 -> bridge becomes quiet (ignoring quota-held topic 99) and restarts.
            self.tg_mock.push_update(self._msg("/stop", thread_id=42))
            await asyncio.wait_for(task1, timeout=10.0)
        finally:
            await bridge1.stop()

        self.tg_mock.clear_calls()
        bridge2 = AgyBridge(self._make_config())
        task2 = asyncio.create_task(bridge2.start())
        try:
            await self._wait_until(
                lambda: all(
                    any(
                        c["payload"].get("message_thread_id") == tid
                        and "Bridge restarted and reconnected." in str(c["payload"].get("text", ""))
                        for c in self.tg_mock.calls_for("sendMessage")
                    )
                    for tid in (42, 77)
                )
            )
            self.assertIsNotNone(bridge2.store.get_quota_hold(99))
            self.assertEqual(len(bridge2.store.list_topic_queues().get(99, ())), 1)
        finally:
            await bridge2.stop()
            task2.cancel()
            try:
                await task2
            except asyncio.CancelledError:
                pass

    async def test_mid_turn_send_immediately_and_emoji_reactions(self) -> None:
        bridge = AgyBridge(self._make_config(mid_turn_mode="send-immediately"))
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            # 1. Start long turn in topic 42 that writes pre_steer.pdf and waits.
            self.tg_mock.push_update(self._msg("SLEEP_SIGINT PRE_STEER_FILE", thread_id=42))
            await self._wait_until(lambda: 42 in bridge.topics and bridge.topics[42].active_run is not None)

            # 2. Send follow-up mid-turn -> immediately steers via SIGINT without "Queued" or "Stopped."
            self.tg_mock.push_update(self._msg("mid-turn steer note", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "mid-turn steer note" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            await self._wait_until(
                lambda: any(
                    c["files"]["document"][0] == "pre_steer.pdf"
                    for c in self.tg_mock.calls_for("sendDocument")
                    if "document" in c.get("files", {})
                )
            )
            all_sent = " ".join(str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            self.assertNotIn("Queued (position", all_sent)
            invocations = [
                json.loads(line)
                for line in (self.ws_dir / "topic_42" / "agy_invocations.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(len(invocations), 2)
            self.assertEqual(invocations[1]["conv_in"], "conv-topic_42")
            self.assertIn("Mid-turn message sent by user", invocations[1]["prompt"])

            # 3. Emoji reactions buffer passively in SQLite without invoking agy or replying.
            bot_msgs = [
                c for c in self.tg_mock.calls_for("sendMessage")
                if "mid-turn steer note" in str(c["payload"].get("text", ""))
            ]
            reacted_msg_id = int(bot_msgs[-1]["message_id"])
            inv_path = self.ws_dir / "topic_42" / "agy_invocations.jsonl"
            inv_count_before = len(inv_path.read_text(encoding="utf-8").splitlines())
            self.tg_mock.clear_calls()

            # Unauthorized reaction rejected and not buffered
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "message_reaction": {
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "message_id": reacted_msg_id,
                        "user": {"id": 99999, "is_bot": False, "first_name": "Evil"},
                        "date": int(time.time()),
                        "old_reaction": [],
                        "new_reaction": [{"type": "emoji", "emoji": "👎"}],
                    },
                }
            )
            # Valid added reaction buffers in topic 42 without starting a turn
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "message_reaction": {
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "message_id": reacted_msg_id,
                        "user": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "date": int(time.time()),
                        "old_reaction": [],
                        "new_reaction": [{"type": "emoji", "emoji": "👍"}],
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    r["message_id"] == reacted_msg_id and r["emoji"] == "👍" and r["action"] == "added"
                    for r in bridge.store.list_pending_reactions(42)
                )
            )
            # Adding 😂 then immediately removing 😂 cancels cleanly
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "message_reaction": {
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "message_id": reacted_msg_id,
                        "user": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "date": int(time.time()),
                        "old_reaction": [{"type": "emoji", "emoji": "👍"}],
                        "new_reaction": [{"type": "emoji", "emoji": "👍"}, {"type": "emoji", "emoji": "😂"}],
                    },
                }
            )
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "message_reaction": {
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "message_id": reacted_msg_id,
                        "user": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "date": int(time.time()),
                        "old_reaction": [{"type": "emoji", "emoji": "👍"}, {"type": "emoji", "emoji": "😂"}],
                        "new_reaction": [{"type": "emoji", "emoji": "👍"}],
                    },
                }
            )
            await self._wait_until(
                lambda: all(r["emoji"] != "😂" for r in bridge.store.list_pending_reactions(42))
                and len(bridge.store.list_pending_reactions(42)) == 1
                and bridge.store.get_meta("last_update_id") is not None
            )
            # Confirm no unauthorized reaction stored and no agy turn / reply triggered
            self.assertEqual(
                [(r["message_id"], r["emoji"], r["action"]) for r in bridge.store.list_pending_reactions(42)],
                [(reacted_msg_id, "👍", "added")],
            )
            self.assertEqual(len(inv_path.read_text(encoding="utf-8").splitlines()), inv_count_before)
            self.assertEqual(self.tg_mock.calls_for("sendMessage"), [])

            # 4. Reaction to a bridge command reply (/status) also buffers without invoking agy
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/status", thread_id=42))
            await self._wait_until(
                lambda: bridge.store._conn.execute(
                    "SELECT message_id FROM messages WHERE thread_id = 42 AND sender = 'bot (bridge)' ORDER BY created_at DESC LIMIT 1"
                ).fetchone()
                is not None
            )
            status_row = bridge.store._conn.execute(
                "SELECT message_id FROM messages WHERE thread_id = 42 AND sender = 'bot (bridge)' ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            self.assertIsNotNone(status_row)
            status_msg_id = int(status_row["message_id"])
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "message_reaction": {
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "message_id": status_msg_id,
                        "user": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "date": int(time.time()),
                        "old_reaction": [],
                        "new_reaction": [{"type": "emoji", "emoji": "🔥"}],
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    r["message_id"] == status_msg_id and r["emoji"] == "🔥" and r["action"] == "added"
                    for r in bridge.store.list_pending_reactions(42)
                )
            )
            self.assertEqual(len(inv_path.read_text(encoding="utf-8").splitlines()), inv_count_before)
            self.assertEqual(self.tg_mock.calls_for("sendMessage"), [])

            # 5. Next user message drains both buffered reactions in ONE agy turn
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("follow up after reactions", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "follow up after reactions" in str(c["payload"].get("text", ""))
                    and "User reacted with 👍 to bot message" in str(c["payload"].get("text", ""))
                    and "User reacted with 🔥 to bot (bridge) message" in str(c["payload"].get("text", ""))
                    and c["payload"].get("message_thread_id") == 42
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            self.assertEqual(len(inv_path.read_text(encoding="utf-8").splitlines()), inv_count_before + 1)
            self.assertEqual(bridge.store.list_pending_reactions(42), [])

            # 6. Removing an already-delivered reaction buffers passively and attaches to next turn
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "message_reaction": {
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "message_id": reacted_msg_id,
                        "user": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "date": int(time.time()),
                        "old_reaction": [{"type": "emoji", "emoji": "👍"}],
                        "new_reaction": [],
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    r["message_id"] == reacted_msg_id and r["emoji"] == "👍" and r["action"] == "removed"
                    for r in bridge.store.list_pending_reactions(42)
                )
            )
            self.assertEqual(len(inv_path.read_text(encoding="utf-8").splitlines()), inv_count_before + 1)
            self.assertEqual(self.tg_mock.calls_for("sendMessage"), [])

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("second follow up", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "second follow up" in str(c["payload"].get("text", ""))
                    and "User removed 👍 reaction from bot message" in str(c["payload"].get("text", ""))
                    and c["payload"].get("message_thread_id") == 42
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            self.assertEqual(len(inv_path.read_text(encoding="utf-8").splitlines()), inv_count_before + 2)
            self.assertEqual(bridge.store.list_pending_reactions(42), [])

            # 7. /new clears pending reactions for the discarded conversation
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "message_reaction": {
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "message_id": reacted_msg_id,
                        "user": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "date": int(time.time()),
                        "old_reaction": [],
                        "new_reaction": [{"type": "emoji", "emoji": "⭐"}],
                    },
                }
            )
            await self._wait_until(lambda: len(bridge.store.list_pending_reactions(42)) == 1)
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/new", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Started a fresh conversation" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            self.assertEqual(bridge.store.list_pending_reactions(42), [])
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_relocates_status_when_interleaved_command_sent(self) -> None:
        bridge = AgyBridge(self._make_config())
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            # Case 1: bot has delete permissions -> old buried status is deleted, final reply posted at bottom
            self.tg_mock.push_update(self._msg("SLEEP_SIGINT", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Long task" in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("sendMessage")
                        + self.tg_mock.calls_for("editMessageText")
                    )
                )
                and any(
                    t["thread_id"] == 42 and t.get("status_msg_id") is not None
                    for t in bridge.store.list_active_turns()
                )
            )
            old_status_id = bridge.store._latest_msg_id[42]

            self.tg_mock.push_update(self._msg("/status", thread_id=42))
            await self._wait_until(
                lambda: bridge.store._conn.execute(
                    "SELECT message_id FROM messages WHERE thread_id = 42 AND sender = 'bot (bridge)' ORDER BY created_at DESC LIMIT 1"
                ).fetchone()
                is not None
            )

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/stop", thread_id=42))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 42 and "Stopped." in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and any(
                    c["payload"].get("message_id") == old_status_id
                    for c in self.tg_mock.calls_for("deleteMessage")
                )
            )
            self.assertFalse(
                any(
                    c["payload"].get("message_id") == old_status_id
                    and "Stopped." in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
            )

            # Case 2: delete denied -> old buried status is edited to fallback text, final reply posted at bottom
            self.tg_mock.fail_delete_message = True
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("SLEEP_SIGINT", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Long task" in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("sendMessage")
                        + self.tg_mock.calls_for("editMessageText")
                    )
                )
                and any(
                    t["thread_id"] == 42 and t.get("status_msg_id") is not None
                    for t in bridge.store.list_active_turns()
                )
            )
            old_status_id2 = bridge.store._latest_msg_id[42]

            prev_bridge_row = bridge.store._conn.execute(
                "SELECT message_id FROM messages WHERE thread_id = 42 AND sender = 'bot (bridge)' ORDER BY created_at DESC LIMIT 1"
            ).fetchone()
            prev_bridge_id = int(prev_bridge_row["message_id"]) if prev_bridge_row else 0
            self.tg_mock.push_update(self._msg("/status", thread_id=42))
            await self._wait_until(
                lambda: (
                    (row := bridge.store._conn.execute(
                        "SELECT message_id FROM messages WHERE thread_id = 42 AND sender = 'bot (bridge)' ORDER BY created_at DESC LIMIT 1"
                    ).fetchone())
                    is not None
                    and int(row["message_id"]) > prev_bridge_id
                )
            )

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("/stop", thread_id=42))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 42 and "Stopped." in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and any(
                    c["payload"].get("message_id") == old_status_id2
                    for c in self.tg_mock.calls_for("deleteMessage")
                )
            )
            self.assertFalse(
                any(
                    c["payload"].get("message_id") == old_status_id2
                    for c in self.tg_mock.calls_for("editMessageText")
                )
            )
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_acp_mode_ask_question_buttons_and_cancel(self) -> None:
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
        bridge = AgyBridge(self._make_config(use_acp=True))
        bridge.runner.settings_path = settings_file
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            # 1. Single-select ask_question -> inline button tap -> follow-up in ACP
            self.tg_mock.push_update(self._msg("ASK_SINGLE", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Pick a fruit?" in str(c["payload"].get("text", ""))
                    and c["payload"].get("reply_markup")
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            q_call = [
                c
                for c in self.tg_mock.calls_for("sendMessage")
                if "Pick a fruit?" in str(c["payload"].get("text", "")) and c["payload"].get("reply_markup")
            ][-1]
            q_msg_id = int(q_call["message_id"])
            kb = q_call["payload"]["reply_markup"]["inline_keyboard"]
            self.assertEqual(len(kb), 2)
            banana_cb = kb[1][0]["callback_data"]

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "callback_query": {
                        "id": "cb_aq_single",
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "message": {"message_id": q_msg_id, "date": int(time.time()), "chat": {"id": -10022222, "type": "supergroup"}},
                        "data": banana_cb,
                        "chat_instance": "1",
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    "Selected:</b> Banana" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
                and any(
                    "Got choice: Banana" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            # 2. Multi-select ask_question -> early submit blocked -> toggle options -> submit
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("ASK_MULTI", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Select tags?" in str(c["payload"].get("text", ""))
                    and c["payload"].get("reply_markup")
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            mq_call = [
                c
                for c in self.tg_mock.calls_for("sendMessage")
                if "Select tags?" in str(c["payload"].get("text", "")) and c["payload"].get("reply_markup")
            ][-1]
            mq_msg_id = int(mq_call["message_id"])
            mkb = mq_call["payload"]["reply_markup"]["inline_keyboard"]
            self.assertEqual(len(mkb), 4)  # 3 options + Submit
            sub_cb = mkb[3][0]["callback_data"]

            # Submitting before choosing anything is rejected cleanly
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "callback_query": {
                        "id": "cb_sub_empty",
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "message": {"message_id": mq_msg_id, "date": int(time.time()), "chat": {"id": -10022222, "type": "supergroup"}},
                        "data": sub_cb,
                        "chat_instance": "1",
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    "Please select an option" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("answerCallbackQuery")
                )
            )

            # Toggle Alpha (0) and Gamma (2), then Submit
            for cid_idx, opt_row, expected_label in (
                ("cb_opt0", 0, "✅ 1. Alpha"),
                ("cb_opt2", 2, "✅ 3. Gamma"),
            ):
                self.tg_mock.push_update(
                    {
                        "update_id": self._next_update_id(),
                        "callback_query": {
                            "id": cid_idx,
                            "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                            "message": {"message_id": mq_msg_id, "date": int(time.time()), "chat": {"id": -10022222, "type": "supergroup"}},
                            "data": mkb[opt_row][0]["callback_data"],
                            "chat_instance": "1",
                        },
                    }
                )
                await self._wait_until(
                    lambda lbl=expected_label: any(
                        lbl in json.dumps(c["payload"].get("reply_markup") or {}, ensure_ascii=False)
                        for c in self.tg_mock.calls_for("editMessageText")
                    )
                )
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "callback_query": {
                        "id": "cb_sub_ok",
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "message": {"message_id": mq_msg_id, "date": int(time.time()), "chat": {"id": -10022222, "type": "supergroup"}},
                        "data": sub_cb,
                        "chat_instance": "1",
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    "Got multi: Alpha, Gamma" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            # 3. Free-text "Other" reply dismisses pending buttons and sends text to ACP
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("ASK_OTHER", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Proceed?" in str(c["payload"].get("text", ""))
                    and c["payload"].get("reply_markup")
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and len(self.tg_mock.calls_for("deleteMessage")) >= 1
            )
            self.tg_mock.push_update(self._msg("Custom option", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Answered via text reply" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
                and any(
                    "Got choice: Custom option" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            # 4. /stop cancels active ACP run and /new closes session
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(self._msg("SLEEP_ACP", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Working in ACP" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
            )
            self.tg_mock.push_update(self._msg("/stop", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Stopped." in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("editMessageText")
                        + self.tg_mock.calls_for("sendMessage")
                    )
                )
            )
            self.tg_mock.push_update(self._msg("/new", thread_id=42))
            await self._wait_until(lambda: bridge.store.get_topic(42)["conversation_id"] is None)
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_markdown_all_features_e2e(self) -> None:
        import xml.etree.ElementTree as ET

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
        bridge = AgyBridge(self._make_config(use_acp=True))
        bridge.runner.settings_path = settings_file
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())
            self.tg_mock.push_update(self._msg("MARKDOWN_SHOWCASE", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Section Title" in str(c["payload"].get("text", ""))
                    and not str(c["payload"].get("text", "")).startswith("⏳ ")
                    and c["payload"].get("parse_mode") == "HTML"
                    for c in (
                        self.tg_mock.calls_for("editMessageText")
                        + self.tg_mock.calls_for("sendMessage")
                    )
                )
            )
            rendered = [
                c["payload"]["text"]
                for c in (
                    self.tg_mock.calls_for("editMessageText")
                    + self.tg_mock.calls_for("sendMessage")
                )
                if "Section Title" in str(c["payload"].get("text", ""))
                and not str(c["payload"].get("text", "")).startswith("⏳ ")
            ][-1]

            # Valid Telegram HTML XML check.
            ET.fromstring(f"<root>{rendered}</root>")

            for expected in (
                "<b>Section Title</b> with <code>MEMORY.md</code>",
                "<b>bold</b>",
                "<b>bold2</b>",
                "<i>italic</i>",
                "<i>under</i>",
                "<b><i>both</i></b>",
                "<s>strike</s>",
                "<tg-spoiler>spoiler</tg-spoiler>",
                "snake_case_var",
                "<code>inline_code</code>",
                "• Bullet 1",
                "  ◦ Nested bullet",
                "• Plus bullet",
                "1. Ordered item",
                "✅ Task done",
                "⬜ Task open",
                "<blockquote>Blockquote with <b>bold</b> and <code>README.md</code></blockquote>",
                '<a href="https://example.com?a=1&amp;b=2">Example</a>',
                "https://example.com/a_b_c",
                "<code>f</code>",
                "[rel](./notes.md)",
                "# Unconverted Heading",
                "\n---\n",
                "| A | B |",
                '<pre><code class="language-python">def greet(name):',
            ):
                self.assertIn(expected, rendered)

            for forbidden in (
                "``",
                "<code> </code>",
                "file://",
                "<b><b>",
                "<i>var</i>",
                "<b>Unconverted Heading</b>",
                "──────────",
                "<code>rel</code>",
            ):
                self.assertNotIn(forbidden, rendered)
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_burst_coalescing_startup_abort_and_retry_after_e2e(self) -> None:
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
        bridge = AgyBridge(self._make_config(use_acp=True, message_burst_delay=0.2))
        bridge.runner.settings_path = settings_file
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            # 1. 0.2s burst coalescing combines two rapid messages into one turn without queuing.
            self.tg_mock.push_update(self._msg("first chunk", thread_id=42))
            await asyncio.sleep(0.04)
            self.tg_mock.push_update(self._msg("second chunk", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "first chunk" in str(c["payload"].get("text", ""))
                    and "second chunk" in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("editMessageText")
                        + self.tg_mock.calls_for("sendMessage")
                    )
                )
            )
            inv42 = [
                json.loads(line)
                for line in (self.ws_dir / "topic_42" / "agy_acp_invocations.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(len(inv42), 1)
            all_sent = " ".join(str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            self.assertNotIn("Queued", all_sent)

            # 2. Startup-window abort (slow ACP session/new): follow-up arrives while turn_busy=True, active_run=None
            self.tg_mock.clear_calls()
            ws99 = bridge._ensure_topic_provisioned(99)
            bridge.store.set_topic_model(99, bridge.config.preset_spec(bridge.config.default_preset))
            (ws99 / "slow_start.flag").write_text("1", encoding="utf-8")

            self.tg_mock.push_update(self._msg("part one slow", thread_id=99))
            await self._wait_until(lambda: 99 in bridge.topics and bridge.topics[99].turn_busy)
            # Send follow-up right inside the 0.35s ACP startup window (while active_run is still None).
            self.tg_mock.push_update(self._msg("part two interrupt", thread_id=99))
            await self._wait_until(
                lambda: any(
                    "part one slow" in str(c["payload"].get("text", ""))
                    and "part two interrupt" in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("editMessageText")
                        + self.tg_mock.calls_for("sendMessage")
                    )
                )
            )
            inv99 = [
                json.loads(line)
                for line in (ws99 / "agy_acp_invocations.jsonl").read_text(encoding="utf-8").splitlines()
            ]
            self.assertEqual(len(inv99), 1)
            all_sent_99 = " ".join(str(c["payload"].get("text", "")) for c in self.tg_mock.calls_for("sendMessage"))
            self.assertNotIn("Queued", all_sent_99)

            # 3. RetryAfter flood-control resilience: 429 retry_after=1 on editMessageText still delivers cleanly.
            self.tg_mock.clear_calls()
            self.tg_mock.fail_next_edit_retry_after = 1
            self.tg_mock.push_update(self._msg("after flood", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "after flood" in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("editMessageText")
                        + self.tg_mock.calls_for("sendMessage")
                    )
                )
            )
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_auto_resumes_interrupted_turn_after_restart_and_crash(self) -> None:
        # 1. Graceful restart (SIGTERM simulation) with an active dispatched turn + queued /compact.
        bridge1 = AgyBridge(self._make_config())
        task1 = asyncio.create_task(bridge1.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())
            self.tg_mock.push_update(self._msg("SLEEP_SIGINT", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Long task" in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("sendMessage")
                        + self.tg_mock.calls_for("editMessageText")
                    )
                )
                and bool(bridge1.store.list_active_turns())
                and bridge1.store.list_active_turns()[0]["status_msg_id"] is not None
            )
            self.tg_mock.push_update(self._msg("/compact", thread_id=42))
            await self._wait_until(
                lambda: any(
                    "Queued /compact" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            bridge1._stop_event.set()
            await task1
        finally:
            await bridge1.stop()

        self.assertFalse(
            any(
                "Stopped." in str(c["payload"].get("text", ""))
                for c in (
                    self.tg_mock.calls_for("sendMessage")
                    + self.tg_mock.calls_for("editMessageText")
                )
            )
        )
        check_store = SessionStore(self.db_path)
        try:
            active_rows = check_store.list_active_turns()
            self.assertEqual(len(active_rows), 1)
            self.assertEqual(active_rows[0]["thread_id"], 42)
            self.assertTrue(active_rows[0]["dispatched"])
            old_status_id = active_rows[0]["status_msg_id"]
            self.assertIsInstance(old_status_id, int)
            queued_rows = check_store.list_topic_queues()
            self.assertIn(42, queued_rows)
            self.assertEqual([item["kind"] for item in queued_rows[42]], ["compact"])
        finally:
            check_store.close()

        self.tg_mock.clear_calls()
        bridge2 = AgyBridge(self._make_config())
        task2 = asyncio.create_task(bridge2.start())
        try:
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_id") == old_status_id
                    for c in self.tg_mock.calls_for("deleteMessage")
                )
                and any(
                    "automatically resuming" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and any(
                    "conv=conv-topic_42" in str(c["payload"].get("text", ""))
                    and "The Telegram bridge restarted"
                    in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and any(
                    "Compacted checkpoint created." in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and not bridge2.store.list_active_turns()
            )
            invocations = [
                json.loads(line)
                for line in (self.ws_dir / "topic_42" / "agy_invocations.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
                if line.strip()
            ]
            self.assertGreaterEqual(len(invocations), 2)
            self.assertEqual(invocations[1]["conv_in"], "conv-topic_42")
        finally:
            await bridge2.stop()
            task2.cancel()
            try:
                await task2
            except asyncio.CancelledError:
                pass

        check_store2 = SessionStore(self.db_path)
        try:
            self.assertEqual(check_store2.list_active_turns(), [])
            self.assertEqual(check_store2.list_topic_queues(), {})
            # 2. Hard crash / reboot simulation before dispatch: replay original prompt cleanly.
            check_store2.upsert_topic(77, self.ws_dir / "topic_77")
            check_store2.upsert_active_turn(
                77,
                kind="prompt",
                prompt="unsent crash prompt",
                dispatched=False,
            )
        finally:
            check_store2.close()

        self.tg_mock.clear_calls()
        bridge3 = AgyBridge(self._make_config())
        task3 = asyncio.create_task(bridge3.start())
        try:
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 77
                    and "Ack: unsent crash prompt" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            # 3. Explicit /stop clears durable active turn and must not auto-resume.
            self.tg_mock.push_update(self._msg("SLEEP_SIGINT", thread_id=88))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 88
                    and "Long task" in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("sendMessage")
                        + self.tg_mock.calls_for("editMessageText")
                    )
                )
            )
            self.tg_mock.push_update(self._msg("/stop", thread_id=88))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 88
                    and "Stopped." in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and not bridge3.store.list_active_turns()
            )
        finally:
            await bridge3.stop()
            task3.cancel()
            try:
                await task3
            except asyncio.CancelledError:
                pass

        check_store3 = SessionStore(self.db_path)
        try:
            self.assertEqual(check_store3.list_active_turns(), [])
            self.assertEqual(check_store3.list_topic_queues(), {})
        finally:
            check_store3.close()

    async def test_quota_exceeded_queues_messages_and_optional_auto_resume_e2e(self) -> None:
        bridge = AgyBridge(self._make_config())
        bridge._quota_buffer_seconds = 0.0
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            ws61 = bridge._ensure_topic_provisioned(61)
            bridge.store.set_topic_model(61, bridge.config.preset_spec(bridge.config.default_preset))
            (ws61 / "quota_hit.flag").write_text("1", encoding="utf-8")
            (ws61 / "quota_0.flag").write_text(str(time.time() + 2.5), encoding="utf-8")

            hold_msg_upd = self._msg("QUOTA_HIT build widget", thread_id=61)
            hold_msg_id = hold_msg_upd["message"]["message_id"]
            self.tg_mock.push_update(hold_msg_upd)
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 61
                    and "Quota reached" in str(c["payload"].get("text", ""))
                    and c["payload"].get("reply_markup")
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            hold = bridge.store.get_quota_hold(61)
            self.assertIsNotNone(hold)
            assert hold is not None
            self.assertTrue(hold["auto_resume"])

            q_calls = [
                c
                for c in self.tg_mock.calls_for("sendMessage")
                if c["payload"].get("message_thread_id") == 61
                and "Quota reached" in str(c["payload"].get("text", ""))
                and c["payload"].get("reply_markup")
            ]
            quota_msg_id = int(q_calls[-1]["message_id"])
            quota_card_text = str(q_calls[-1]["payload"].get("text", ""))
            self.assertIn("auto-resume scheduled", quota_card_text)
            self.assertIn("Will automatically resume", quota_card_text)
            cb_data = [
                btn["callback_data"]
                for row in q_calls[-1]["payload"]["reply_markup"]["inline_keyboard"]
                for btn in row
            ]
            self.assertEqual(cb_data, ["qr:unschedule:61"])

            # Editing the paused held prompt updates it in place instead of queueing an edit notice.
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": hold_msg_id,
                        "message_thread_id": 61,
                        "date": int(time.time()),
                        "edit_date": int(time.time()),
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "text": "QUOTA_HIT build v2 widget",
                    },
                }
            )
            await self._wait_until(
                lambda: (bridge.store.get_quota_hold(61) or {}).get("prompt")
                == "QUOTA_HIT build v2 widget"
            )

            # Queue follow-up user messages while quota is held, edit one, and delete another.
            q1_upd = self._msg("queued msg 1", thread_id=61)
            q1_id = q1_upd["message"]["message_id"]
            q2_upd = self._msg("queued msg 2", thread_id=61)
            q2_id = q2_upd["message"]["message_id"]
            self.tg_mock.push_update(q1_upd)
            self.tg_mock.push_update(q2_upd)
            await self._wait_until(
                lambda: len(bridge.store.list_topic_queues().get(61, [])) == 2
            )
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": q1_id,
                        "message_thread_id": 61,
                        "date": int(time.time()),
                        "edit_date": int(time.time()),
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "text": "queued msg 1 edited",
                    },
                }
            )
            self.tg_mock.deleted_message_ids.add(q2_id)
            await self._wait_until(
                lambda: bridge.store.list_topic_queues()[61][0]["text"]
                == "queued msg 1 edited"
            )

            inv_before = [
                json.loads(line)
                for line in (ws61 / "agy_invocations.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
                if line.strip()
            ]
            self.assertEqual(len(inv_before), 1)

            # Tap inline button to cancel default auto-resume, then re-enable it.
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "callback_query": {
                        "id": "cb_qr_unsched_61",
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "message": {
                            "message_id": quota_msg_id,
                            "message_thread_id": 61,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        },
                        "data": "qr:unschedule:61",
                        "chat_instance": "1",
                    },
                }
            )
            await self._wait_until(
                lambda: not bool((bridge.store.get_quota_hold(61) or {}).get("auto_resume"))
                and any(
                    c["payload"].get("callback_query_id") == "cb_qr_unsched_61"
                    and c["payload"].get("text") == "Scheduled auto-resume cancelled."
                    for c in self.tg_mock.calls_for("answerCallbackQuery")
                )
                and any(
                    c["payload"].get("message_id") == quota_msg_id
                    and "auto-resume scheduled" not in str(c["payload"].get("text", ""))
                    and [
                        btn["callback_data"]
                        for row in (c["payload"].get("reply_markup") or {}).get("inline_keyboard", [])
                        for btn in row
                    ]
                    == ["qr:schedule:61"]
                    for c in self.tg_mock.calls_for("editMessageText")
                )
            )
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "callback_query": {
                        "id": "cb_qr_sched_61",
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "message": {
                            "message_id": quota_msg_id,
                            "message_thread_id": 61,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        },
                        "data": "qr:schedule:61",
                        "chat_instance": "1",
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_id") == quota_msg_id
                    and "auto-resume scheduled" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
                and any(
                    c["payload"].get("callback_query_id") == "cb_qr_sched_61"
                    and c["payload"].get("text") == "Auto-resume scheduled!"
                    for c in self.tg_mock.calls_for("answerCallbackQuery")
                )
            )

            # Wait for timer release and verify edited prompt + edited followup ran without deleted followup or edit wrapper.
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 61
                    and "build v2 widget" in str(c["payload"].get("text", ""))
                    and "queued msg 1 edited" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and any(
                    c["payload"].get("message_id") == quota_msg_id
                    and "Resumed automatically" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                ),
                timeout=6.0,
            )
            self.assertIsNone(bridge.store.get_quota_hold(61))
            self.assertNotIn(61, bridge.store.list_topic_queues())
            inv_after = [
                json.loads(line)
                for line in (ws61 / "agy_invocations.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
                if line.strip()
            ]
            self.assertEqual(len(inv_after), 2)
            resumed_prompt = inv_after[1]["prompt"]
            self.assertIn("build v2 widget", resumed_prompt)
            self.assertIn("queued msg 1 edited", resumed_prompt)
            self.assertNotIn("queued msg 2", resumed_prompt)
            self.assertNotIn("User edited their previous message", resumed_prompt)

            # Original quota notice was NOT deleted and preserves reason + outcome footer.
            self.assertFalse(
                any(
                    c["payload"].get("message_id") == quota_msg_id
                    for c in self.tg_mock.calls_for("deleteMessage")
                )
            )
            final_q61_edits = [
                c
                for c in self.tg_mock.calls_for("editMessageText")
                if c["payload"].get("message_id") == quota_msg_id
            ]
            self.assertTrue(final_q61_edits)
            final_q61_text = str(final_q61_edits[-1]["payload"].get("text", ""))
            self.assertIn("Quota reached", final_q61_text)
            self.assertIn("Individual quota reached", final_q61_text)
            self.assertIn("Resumed automatically", final_q61_text)
            self.assertEqual(
                final_q61_edits[-1]["payload"]
                .get("reply_markup", {})
                .get("inline_keyboard", []),
                [],
            )

            # /resume when idle replies cleanly; /stop without `all` keeps queued msgs; /resume executes them.
            ws62 = bridge._ensure_topic_provisioned(62)
            bridge.store.set_topic_model(62, bridge.config.preset_spec(bridge.config.default_preset))
            self.tg_mock.push_update(self._msg("/resume", thread_id=62))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 62
                    and "No active quota hold" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            (ws62 / "quota_hit.flag").write_text("1", encoding="utf-8")
            (ws62 / "quota_0.flag").write_text(str(time.time() + 10.0), encoding="utf-8")
            self.tg_mock.push_update(self._msg("QUOTA_HIT manual check", thread_id=62))
            await self._wait_until(
                lambda: bridge.store.get_quota_hold(62) is not None
                and (bridge.store.get_quota_hold(62) or {}).get("notice_msg_id") is not None
            )
            hold62 = bridge.store.get_quota_hold(62)
            assert hold62 is not None
            self.assertTrue(bool(hold62["auto_resume"]))
            q62_msg_id = int(hold62["notice_msg_id"])
            self.tg_mock.push_update(self._msg("wait for manual resume", thread_id=62))
            await self._wait_until(
                lambda: len(bridge.store.list_topic_queues().get(62, [])) == 1
            )
            # Auto-resume is enabled by default; /stop (without `all`) unschedules without discarding queue.
            self.tg_mock.push_update(self._msg("/stop", thread_id=62))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 62
                    and "Cancelled scheduled auto-resume" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            self.assertEqual(len(bridge.store.list_topic_queues().get(62, [])), 1)
            self.assertFalse(bool((bridge.store.get_quota_hold(62) or {}).get("auto_resume")))

            # Now send /resume -> releases hold and runs held + queued message together.
            self.tg_mock.push_update(self._msg("/resume", thread_id=62))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 62
                    and "manual check" in str(c["payload"].get("text", ""))
                    and "wait for manual resume" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and any(
                    c["payload"].get("message_id") == q62_msg_id
                    and "Resumed manually via /resume" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
            )
            q62_edits = [
                c
                for c in self.tg_mock.calls_for("editMessageText")
                if c["payload"].get("message_id") == q62_msg_id
            ]
            self.assertTrue(q62_edits)
            self.assertIn("Resumed manually via /resume", str(q62_edits[-1]["payload"].get("text", "")))
            self.assertIn("Quota reached", str(q62_edits[-1]["payload"].get("text", "")))

            # /stop all cancels hold, discards queued follow-ups, and preserves quota notice with footer.
            ws63 = bridge._ensure_topic_provisioned(63)
            bridge.store.set_topic_model(63, bridge.config.preset_spec(bridge.config.default_preset))
            (ws63 / "quota_hit.flag").write_text("1", encoding="utf-8")
            (ws63 / "quota_0.flag").write_text(str(time.time() + 10.0), encoding="utf-8")
            self.tg_mock.push_update(self._msg("QUOTA_HIT stop all test", thread_id=63))
            await self._wait_until(
                lambda: bridge.store.get_quota_hold(63) is not None
                and (bridge.store.get_quota_hold(63) or {}).get("notice_msg_id") is not None
            )
            hold63 = bridge.store.get_quota_hold(63)
            assert hold63 is not None
            q63_msg_id = int(hold63["notice_msg_id"])
            self.tg_mock.push_update(self._msg("discard this", thread_id=63))
            await self._wait_until(
                lambda: len(bridge.store.list_topic_queues().get(63, [])) == 1
            )
            self.tg_mock.push_update(self._msg("/stop all", thread_id=63))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_id") == q63_msg_id
                    and "Hold cancelled via /stop all" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("editMessageText")
                )
            )
            self.assertIsNone(bridge.store.get_quota_hold(63))
            self.assertNotIn(63, bridge.store.list_topic_queues())
            inv63 = [
                json.loads(line)
                for line in (ws63 / "agy_invocations.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
                if line.strip()
            ]
            self.assertEqual(len(inv63), 1)
            q63_final_edit = [
                c
                for c in self.tg_mock.calls_for("editMessageText")
                if c["payload"].get("message_id") == q63_msg_id
            ][-1]
            self.assertIn("Quota reached", str(q63_final_edit["payload"].get("text", "")))
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_edited_message_forwarded_and_interrupts_active_turn(self) -> None:
        bridge = AgyBridge(self._make_config())
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            first_msg_upd = self._msg("SLEEP_SIGINT initial task", thread_id=55)
            first_msg_id = first_msg_upd["message"]["message_id"]
            self.tg_mock.push_update(first_msg_upd)
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 55
                    and "Long task" in str(c["payload"].get("text", ""))
                    for c in (
                        self.tg_mock.calls_for("sendMessage")
                        + self.tg_mock.calls_for("editMessageText")
                    )
                )
            )

            # Edit while active -> interrupts active turn and steers new text directly.
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": first_msg_id,
                        "message_thread_id": 55,
                        "date": int(time.time()),
                        "edit_date": int(time.time()),
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "text": "actually do task B",
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 55
                    and "User edited their previous message"
                    in str(c["payload"].get("text", ""))
                    and "actually do task B" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and not bridge.store.list_active_turns()
            )
            self.assertFalse(
                any(
                    c["payload"].get("message_thread_id") == 55
                    and "Stopped." in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            # Edit while idle -> forwarded cleanly and answered.
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": first_msg_id,
                        "message_thread_id": 55,
                        "date": int(time.time()),
                        "edit_date": int(time.time()),
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "text": "idle follow-up edit",
                    },
                }
            )
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 55
                    and "actually do task B" in str(c["payload"].get("text", ""))
                    and "idle follow-up edit" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and not bridge.store.list_active_turns()
            )
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_queued_edit_and_delete_behind_compact_e2e(self) -> None:
        bridge = AgyBridge(self._make_config())
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            ws66 = bridge._ensure_topic_provisioned(66)
            self.tg_mock.push_update(self._msg("setup compact session", thread_id=66))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 66
                    and "setup compact session" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            (ws66 / "slow_compact.flag").write_text("1", encoding="utf-8")
            self.tg_mock.push_update(self._msg("/compact", thread_id=66))
            await self._wait_until(
                lambda: 66 in bridge.topics and bridge.topics[66].active_kind == "compact"
            )

            m1_upd = self._msg("old behind compact", thread_id=66)
            m1_id = m1_upd["message"]["message_id"]
            m2_upd = self._msg("delete behind compact", thread_id=66)
            m2_id = m2_upd["message"]["message_id"]
            self.tg_mock.push_update(m1_upd)
            self.tg_mock.push_update(m2_upd)
            await self._wait_until(
                lambda: len(bridge.store.list_topic_queues().get(66, [])) == 2
            )

            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": m1_id,
                        "message_thread_id": 66,
                        "date": int(time.time()),
                        "edit_date": int(time.time()),
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "text": "new behind compact",
                    },
                }
            )
            self.tg_mock.deleted_message_ids.add(m2_id)

            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 66
                    and "new behind compact" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
                and not bridge.store.list_active_turns(),
                timeout=6.0,
            )

            inv66 = [
                json.loads(line)
                for line in (ws66 / "agy_invocations.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
                if line.strip()
            ]
            # Expect: setup, /compact, new behind compact
            self.assertEqual(len(inv66), 3)
            last_prompt = inv66[-1]["prompt"]
            self.assertIn("new behind compact", last_prompt)
            self.assertNotIn("old behind compact", last_prompt)
            self.assertNotIn("delete behind compact", last_prompt)
            self.assertNotIn("User edited their previous message", last_prompt)
            self.assertTrue(
                any(
                    c["payload"].get("message_thread_id") == 66
                    and "Updated queued message in place."
                    in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_unknown_command_rejected_and_unix_paths_preserved_e2e(self) -> None:
        bridge = AgyBridge(self._make_config())
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            ws67 = bridge._ensure_topic_provisioned(67)
            self.tg_mock.push_update(self._msg("/abcd", thread_id=67))
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 67
                    and "Unknown command" in str(c["payload"].get("text", ""))
                    and "/abcd" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            reply_texts = [
                str(c["payload"].get("text", ""))
                for c in self.tg_mock.calls_for("sendMessage")
                if c["payload"].get("message_thread_id") == 67
            ]
            self.assertTrue(
                any(
                    "❓ Unknown command <code>/abcd</code>\n\n" in t
                    and "<code>MEMORY.md</code>" in t
                    and "List or re-send artifacts in this topic&#x27;s outbox" in t
                    and "Restart the bridge now (/restart idle to wait until quiet, /restart cancel)" in t
                    and "Reboot the machine hosting the service" in t
                    and "agy-bridge.service" not in t
                    and "service/compact" not in t
                    for t in reply_texts
                )
            )

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                self._msg("/abcd@test_agy_bot extra arg", thread_id=67)
            )
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 67
                    and "Unknown command" in str(c["payload"].get("text", ""))
                    and "/abcd" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )

            # Command addressed to a different bot should be ignored completely.
            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                self._msg("/othercmd@someone_else_bot", thread_id=67)
            )
            await asyncio.sleep(0.15)
            self.assertEqual(
                [
                    c
                    for c in self.tg_mock.calls_for("sendMessage")
                    if c["payload"].get("message_thread_id") == 67
                ],
                [],
            )
            self.assertFalse((ws67 / "agy_invocations.jsonl").exists())

            # Unix paths tagged by Telegram as a leading bot_command entity still pass through.
            self.tg_mock.push_update(
                self._msg(
                    "/home/agy/bridge/bridge.py",
                    thread_id=67,
                    extra={
                        "entities": [{"offset": 0, "length": 5, "type": "bot_command"}]
                    },
                )
            )
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 67
                    and "Ack: /home/agy/bridge/bridge.py"
                    in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            inv67 = [
                json.loads(line)
                for line in (ws67 / "agy_invocations.jsonl")
                .read_text(encoding="utf-8")
                .splitlines()
                if line.strip()
            ]
            self.assertEqual(len(inv67), 1)
            self.assertEqual(inv67[0]["prompt"], "/home/agy/bridge/bridge.py")
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_reply_to_user_agent_bridge_and_command_messages_e2e(self) -> None:
        bridge = AgyBridge(self._make_config())
        bridge._quota_buffer_seconds = 0.0
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            ws68 = bridge._ensure_topic_provisioned(68)
            bridge.store.set_topic_model(
                68, bridge.config.preset_spec(bridge.config.default_preset)
            )

            # 1. Normal forum-topic post with Telegram's automatic root reply must NOT be treated as a reply.
            u1_upd = self._msg(
                "topic opener",
                thread_id=68,
                extra={
                    "reply_to_message": {
                        "message_id": 68,
                        "message_thread_id": 68,
                        "date": int(time.time()),
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "forum_topic_created": {"name": "Topic 68", "icon_color": 7322096},
                    }
                },
            )
            u1_id = u1_upd["message"]["message_id"]
            self.tg_mock.push_update(u1_upd)
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 68
                    and "Ack: topic opener" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            agent1_call = [
                c
                for c in self.tg_mock.calls_for("sendMessage")
                if c["payload"].get("message_thread_id") == 68
                and "Ack: topic opener" in str(c["payload"].get("text", ""))
            ][-1]
            agent1_id = int(agent1_call["message_id"])

            def _inv68() -> list[dict[str, Any]]:
                return [
                    json.loads(line)
                    for line in (ws68 / "agy_invocations.jsonl")
                    .read_text(encoding="utf-8")
                    .splitlines()
                    if line.strip()
                ]

            self.assertEqual(len(_inv68()), 1)
            self.assertEqual(_inv68()[0]["prompt"], "topic opener")

            # 2. Send /abcd (caught by bridge), then reply to the bridge's long response (>250 chars).
            self.tg_mock.clear_calls()
            cmd_upd = self._msg("/abcd", thread_id=68)
            cmd_id = cmd_upd["message"]["message_id"]
            self.tg_mock.push_update(cmd_upd)
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == 68
                    and "Unknown command" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            bridge_call = [
                c
                for c in self.tg_mock.calls_for("sendMessage")
                if c["payload"].get("message_thread_id") == 68
                and "Unknown command" in str(c["payload"].get("text", ""))
            ][-1]
            bridge_msg_id = int(bridge_call["message_id"])
            full_bridge_plain = (
                "❓ Unknown command /abcd\n\n"
                "Available commands:\n"
                "• /stop — Abort the active agy run immediately (/stop all clears queue)\n"
                "• /resume — Resume a paused quota hold immediately (with queued messages)\n"
                "• /new — Start a fresh conversation in this topic (keeps files & MEMORY.md)\n"
                "• /reboot — Reboot the machine hosting the service"
            )
            self.assertGreater(len(full_bridge_plain), 250)

            self.tg_mock.clear_calls()
            self.tg_mock.push_update(
                self._msg(
                    "what does the last line mean?",
                    thread_id=68,
                    extra={
                        "reply_to_message": {
                            "message_id": bridge_msg_id,
                            "message_thread_id": 68,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                            "from": {"id": 999, "is_bot": True, "first_name": "TestAgy"},
                            "text": full_bridge_plain,
                        }
                    },
                )
            )
            await self._wait_until(lambda: len(_inv68()) == 2)
            p_bridge = _inv68()[1]["prompt"]
            self.assertIn("bridge message", p_bridge)
            self.assertIn("not previously seen by you", p_bridge)
            self.assertIn("Reboot the machine hosting the service", p_bridge)
            self.assertIn("what does the last line mean?", p_bridge)

            # 3. Reply to user's own /abcd command caught by bridge.
            self.tg_mock.push_update(
                self._msg(
                    "why didn't this work?",
                    thread_id=68,
                    extra={
                        "reply_to_message": {
                            "message_id": cmd_id,
                            "message_thread_id": 68,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                            "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                            "text": "/abcd",
                        }
                    },
                )
            )
            await self._wait_until(lambda: len(_inv68()) == 3)
            p_cmd = _inv68()[2]["prompt"]
            self.assertIn("command handled by the bridge", p_cmd)
            self.assertIn("not previously seen by you", p_cmd)
            self.assertIn("/abcd", p_cmd)
            self.assertIn("why didn't this work?", p_cmd)

            # 4. Reply to an agent message with a partial quote.
            self.tg_mock.push_update(
                self._msg(
                    "focus on this part",
                    thread_id=68,
                    extra={
                        "quote": {"text": "quoted snippet", "position": 4},
                        "reply_to_message": {
                            "message_id": agent1_id,
                            "message_thread_id": 68,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                            "from": {"id": 999, "is_bot": True, "first_name": "TestAgy"},
                            "text": "Agent said quoted snippet in full reply",
                        },
                    },
                )
            )
            await self._wait_until(lambda: len(_inv68()) == 4)
            p_agent = _inv68()[3]["prompt"]
            self.assertIn("your earlier message", p_agent)
            self.assertIn('quoted excerpt:\n"quoted snippet"', p_agent)
            self.assertIn("Agent said quoted snippet in full reply", p_agent)
            self.assertIn("focus on this part", p_agent)

            # 5. Reply to user's own earlier normal message.
            self.tg_mock.push_update(
                self._msg(
                    "actually revisit this",
                    thread_id=68,
                    extra={
                        "reply_to_message": {
                            "message_id": u1_id,
                            "message_thread_id": 68,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                            "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                            "text": "topic opener",
                        }
                    },
                )
            )
            await self._wait_until(lambda: len(_inv68()) == 5)
            p_user = _inv68()[4]["prompt"]
            self.assertIn("their earlier message", p_user)
            self.assertIn("topic opener", p_user)
            self.assertIn("actually revisit this", p_user)

            # 6. Reply to a media-only document message without text/caption.
            doc_mid = self.tg_mock.alloc_message_id()
            self.tg_mock.push_update(
                self._msg(
                    "check this PDF",
                    thread_id=68,
                    extra={
                        "reply_to_message": {
                            "message_id": doc_mid,
                            "message_thread_id": 68,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                            "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                            "document": {
                                "file_id": "fdoc",
                                "file_unique_id": "udoc",
                                "file_name": "chart.pdf",
                            },
                        }
                    },
                )
            )
            await self._wait_until(lambda: len(_inv68()) == 6)
            p_media = _inv68()[5]["prompt"]
            self.assertIn("[document: chart.pdf]", p_media)
            self.assertIn("check this PDF", p_media)

            # 6b. Forwarded message includes forward_origin provenance; replying to it preserves that provenance.
            fwd_origin = {
                "type": "user",
                "date": 1764684840,
                "sender_user": {
                    "id": 999,
                    "is_bot": True,
                    "first_name": "TestAgy",
                    "username": "test_agy_bot",
                },
            }
            fwd_upd = self._msg(
                "original bot note forwarded here",
                thread_id=68,
                extra={"forward_origin": fwd_origin},
            )
            fwd_mid = fwd_upd["message"]["message_id"]
            self.tg_mock.push_update(fwd_upd)
            await self._wait_until(lambda: len(_inv68()) == 7)
            p_fwd = _inv68()[6]["prompt"]
            self.assertTrue(
                p_fwd.startswith("[Forwarded from TestAgy (@test_agy_bot, this bot), originally sent "),
                p_fwd,
            )
            self.assertIn("original bot note forwarded here", p_fwd)

            self.tg_mock.push_update(
                self._msg(
                    "replying to the forwarded message",
                    thread_id=68,
                    extra={
                        "reply_to_message": {
                            "message_id": fwd_mid,
                            "message_thread_id": 68,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                            "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                            "text": "original bot note forwarded here",
                            "forward_origin": fwd_origin,
                        }
                    },
                )
            )
            await self._wait_until(lambda: len(_inv68()) == 8)
            p_fwd_reply = _inv68()[7]["prompt"]
            self.assertIn(
                "— forwarded from TestAgy (@test_agy_bot, this bot), originally sent ",
                p_fwd_reply,
            )
            self.assertIn("replying to the forwarded message", p_fwd_reply)

            # 7. Editing a queued reply while on quota hold updates text while preserving reply context.
            (ws68 / "quota_hit.flag").write_text("1", encoding="utf-8")
            (ws68 / "quota_0.flag").write_text(str(time.time() + 10.0), encoding="utf-8")
            self.tg_mock.push_update(self._msg("QUOTA_HIT hold", thread_id=68))
            await self._wait_until(
                lambda: bridge.store.get_quota_hold(68) is not None
            )
            q_reply_upd = self._msg(
                "initial reply question",
                thread_id=68,
                extra={
                    "reply_to_message": {
                        "message_id": bridge_msg_id,
                        "message_thread_id": 68,
                        "date": int(time.time()),
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "from": {"id": 999, "is_bot": True, "first_name": "TestAgy"},
                        "text": full_bridge_plain,
                    }
                },
            )
            q_reply_id = q_reply_upd["message"]["message_id"]
            self.tg_mock.push_update(q_reply_upd)
            await self._wait_until(
                lambda: len(bridge.store.list_topic_queues().get(68, [])) == 1
            )
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": q_reply_id,
                        "message_thread_id": 68,
                        "date": int(time.time()),
                        "edit_date": int(time.time()),
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "text": "revised reply question",
                    },
                }
            )
            await self._wait_until(
                lambda: "revised reply question"
                in bridge.store.list_topic_queues()[68][0]["text"]
            )
            edited_q_text = bridge.store.list_topic_queues()[68][0]["text"]
            self.assertIn("bridge message", edited_q_text)
            self.assertIn(full_bridge_plain, edited_q_text)
            self.assertIn("revised reply question", edited_q_text)
            self.assertNotIn("initial reply question", edited_q_text)
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def _run_cli_json(
        self, *args: str, cwd: Path | None = None, expect_ok: bool = True
    ) -> tuple[int, dict[str, Any] | None, str]:
        proc = await asyncio.create_subprocess_exec(
            str(self.cli_bin),
            *args,
            "--socket",
            str(self.sock_path),
            cwd=str(cwd or self.ws_dir),
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        out_b, err_b = await proc.communicate()
        out_s = out_b.decode("utf-8", errors="replace").strip()
        err_s = err_b.decode("utf-8", errors="replace").strip()
        if expect_ok:
            self.assertEqual(proc.returncode, 0, f"cli {args} failed: {err_s}")
        parsed = json.loads(out_s) if out_s else None
        return proc.returncode or 0, parsed, err_s

    async def test_cli_topics_messages_query_verify_live_ambiguity_and_delete_age(self) -> None:
        bridge = AgyBridge(self._make_config())
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            # 1. Create two topics with duplicate labels to verify `topics` and label ambiguity checks.
            _, t1_res, _ = await self._run_cli_json("create-topic", "Playlist")
            _, t2_res, _ = await self._run_cli_json("create-topic", "Playlist")
            assert t1_res is not None and t2_res is not None
            tid1 = int(t1_res["thread_id"])
            tid2 = int(t2_res["thread_id"])
            self.assertNotEqual(tid1, tid2)

            _, topics_res, _ = await self._run_cli_json("topics")
            assert topics_res is not None
            self.assertTrue(topics_res["ok"])
            by_tid = {int(t["thread_id"]): t for t in topics_res["topics"]}
            self.assertIn(tid1, by_tid)
            self.assertIn(tid2, by_tid)

            rc_ambig, _, err_ambig = await self._run_cli_json(
                "messages", "-t", "Playlist", expect_ok=False
            )
            self.assertNotEqual(rc_ambig, 0)
            self.assertIn("Ambiguous topic label", err_ambig)

            # 2. Populate topic 1 with user text+edit, incoming audio, IPC audio, and bot reply.
            upd_text = self._msg("hello alpha topic", thread_id=tid1)
            msg_text_id = upd_text["message"]["message_id"]
            self.tg_mock.push_update(upd_text)
            await self._wait_until(
                lambda: any(
                    c["payload"].get("message_thread_id") == tid1
                    and "hello alpha topic" in str(c["payload"].get("text", ""))
                    for c in self.tg_mock.calls_for("sendMessage")
                )
            )
            orig_ref = bridge.store.get_message_ref(msg_text_id)
            self.assertIsNotNone(orig_ref)
            assert orig_ref is not None
            orig_sent_at = orig_ref["sent_at"]

            # Edit the user message and confirm sent_at stays intact while edited_at is populated.
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": msg_text_id,
                        "message_thread_id": tid1,
                        "date": int(orig_sent_at),
                        "edit_date": int(orig_sent_at) + 30,
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "text": "edited שלום message",
                    },
                }
            )
            await self._wait_until(
                lambda: (bridge.store.get_message_ref(msg_text_id) or {}).get("edited_at") is not None
            )
            edited_ref = bridge.store.get_message_ref(msg_text_id)
            assert edited_ref is not None
            self.assertEqual(edited_ref["sent_at"], orig_sent_at)

            # Send incoming user audio + IPC audio file.
            self.tg_mock.files["faud1"] = ("audio/01.mp3", b"ID3AUDIO")
            upd_audio = self._msg(
                None,
                thread_id=tid1,
                extra={
                    "media_group_id": "album-99",
                    "reply_to_message": {
                        "message_id": msg_text_id,
                        "message_thread_id": tid1,
                        "date": int(time.time()),
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "text": "edited שלום message",
                    },
                    "audio": {
                        "file_id": "faud1",
                        "file_unique_id": "uaud1",
                        "file_name": "01.mp3",
                        "duration": 10,
                    },
                },
            )
            in_audio_id = upd_audio["message"]["message_id"]
            self.tg_mock.push_update(upd_audio)
            await self._wait_until(
                lambda: bridge.store.get_message_ref(in_audio_id) is not None
            )

            mp3_path = self.root / "02.mp3"
            mp3_path.write_bytes(b"ID3")
            await self._run_cli_json("send", "-t", str(tid1), "-f", str(mp3_path))

            # 3. Query messages via CLI filters.
            _, msgs_full, _ = await self._run_cli_json(
                "messages", "-t", str(tid1), "--all", "--full"
            )
            assert msgs_full is not None
            self.assertGreaterEqual(msgs_full["count"], 3)
            for m in msgs_full["messages"]:
                self.assertIn("text", m)
                self.assertIn("sent_at_iso", m)
                self.assertIn("age_hours", m)

            _, audio_only, _ = await self._run_cli_json(
                "messages", "-t", str(tid1), "--kind", "audio"
            )
            assert audio_only is not None
            self.assertEqual([m["filename"] for m in audio_only["messages"]], ["01.mp3", "02.mp3"])
            self.assertEqual(audio_only["messages"][0]["media_group_id"], "album-99")
            self.assertEqual(audio_only["messages"][0]["reply_to_message_id"], msg_text_id)
            self.assertNotIn("text", audio_only["messages"][0])

            _, search_res, _ = await self._run_cli_json(
                "messages", "--all-topics", "--sender", "user", "--search", "שלום", "--limit", "1"
            )
            assert search_res is not None
            self.assertEqual([m["message_id"] for m in search_res["messages"]], [msg_text_id])

            first_audio_id = audio_only["messages"][0]["message_id"]
            second_audio_id = audio_only["messages"][1]["message_id"]
            _, ids_res, _ = await self._run_cli_json(
                "messages", "-t", str(tid1), "--ids", f"{first_audio_id},{second_audio_id}"
            )
            assert ids_res is not None
            self.assertEqual([m["message_id"] for m in ids_res["messages"]], [first_audio_id, second_audio_id])

            _, after_res, _ = await self._run_cli_json(
                "messages", "-t", str(tid1), "--after", str(first_audio_id), "--before", str(second_audio_id + 1), "--kind", "audio"
            )
            assert after_res is not None
            self.assertEqual([m["message_id"] for m in after_res["messages"]], [second_audio_id])

            # 4. Copy audio messages into tid2 and check carried-over metadata.
            audio_ids_str = ",".join(str(m["message_id"]) for m in audio_only["messages"])
            _, copy_res, _ = await self._run_cli_json(
                "copy-messages", audio_ids_str, "-t", str(tid2), "--silent"
            )
            assert copy_res is not None
            self.assertEqual(copy_res["thread_id"], tid2)
            _, tid2_msgs, _ = await self._run_cli_json("messages", "-t", str(tid2), "--full")
            assert tid2_msgs is not None
            self.assertEqual([m["kind"] for m in tid2_msgs["messages"]], ["audio", "audio"])
            self.assertEqual([m["filename"] for m in tid2_msgs["messages"]], ["01.mp3", "02.mp3"])
            self.assertEqual(
                [m["copied_from_id"] for m in tid2_msgs["messages"]],
                [m["message_id"] for m in audio_only["messages"]],
            )

            # 5. --verify-live detects messages manually deleted by the user in Telegram.
            self.tg_mock.deleted_message_ids.add(in_audio_id)
            _, live_res, _ = await self._run_cli_json(
                "messages", "-t", str(tid1), "--verify-live"
            )
            assert live_res is not None
            self.assertTrue(live_res["verified_live"])
            self.assertIn(in_audio_id, live_res["newly_marked_deleted"])
            self.assertNotIn(in_audio_id, [m["message_id"] for m in live_res["messages"]])

            _, inc_del_res, _ = await self._run_cli_json(
                "messages", "-t", str(tid1), "--include-deleted"
            )
            assert inc_del_res is not None
            del_row = next(
                m for m in inc_del_res["messages"] if m["message_id"] == in_audio_id
            )
            self.assertIsNotNone(del_row["deleted_at"])

            # 6. delete-messages skips >48h messages with too_old_ids warning while deleting recent ones.
            old_mid = self.tg_mock.alloc_message_id()
            bridge.store.record_message(
                old_mid,
                tid1,
                "bot",
                "ancient message",
                kind="text",
                full_text="ancient message",
                sent_at=time.time() - 50 * 3600,
            )
            fresh_mid = audio_only["messages"][1]["message_id"]
            self.tg_mock.clear_calls()
            _, del_age_res, _ = await self._run_cli_json(
                "delete-messages", f"{old_mid},{fresh_mid}"
            )
            assert del_age_res is not None
            self.assertTrue(del_age_res["ok"])
            self.assertEqual(del_age_res["deleted"], 1)
            self.assertEqual(del_age_res["message_ids"], [fresh_mid])
            self.assertEqual(del_age_res["too_old_ids"], [old_mid])
            self.assertIn("48 hours", del_age_res.get("warning", ""))
            self.assertEqual(
                [c["payload"].get("message_ids") for c in self.tg_mock.calls_for("deleteMessages")],
                [[fresh_mid]],
            )
            self.assertIsNone((bridge.store.get_message_ref(old_mid) or {}).get("deleted_at"))
            self.assertIsNotNone((bridge.store.get_message_ref(fresh_mid) or {}).get("deleted_at"))
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    async def test_full_telegram_context_metadata_and_topic_rename_e2e(self) -> None:
        bridge = AgyBridge(self._make_config(message_burst_delay=0.0))
        task = asyncio.create_task(bridge.start())
        try:
            await self._wait_until(lambda: self.sock_path.exists())

            tid = 69
            self.tg_mock.push_update(
                self._msg(
                    None,
                    thread_id=tid,
                    extra={"forum_topic_created": {"name": "OrigTopic", "icon_color": 7322096}},
                )
            )
            await self._wait_until(
                lambda: (bridge.store.get_topic(tid) or {}).get("label") == "OrigTopic"
            )
            ws69 = bridge.workspaces.workspace_for_thread(tid)

            def _inv69() -> list[dict[str, Any]]:
                inv_path = ws69 / "agy_invocations.jsonl"
                if not inv_path.exists():
                    return []
                return [
                    json.loads(line)
                    for line in inv_path.read_text(encoding="utf-8").splitlines()
                    if line.strip()
                ]

            # 1. Rename + close + reopen service messages must NOT overwrite on future msgs or trigger closed turn.
            self.tg_mock.push_update(
                self._msg(None, thread_id=tid, extra={"forum_topic_edited": {"name": "PaperSnowflake"}})
            )
            self.tg_mock.push_update(
                self._msg(None, thread_id=tid, extra={"forum_topic_closed": {}})
            )
            self.tg_mock.push_update(
                self._msg(None, thread_id=tid, extra={"forum_topic_reopened": {}})
            )
            await self._wait_until(
                lambda: (bridge.store.get_topic(tid) or {}).get("label") == "PaperSnowflake"
                and len(bridge._pending_topic_notes.get(tid, [])) >= 3
            )
            self.assertEqual(len(_inv69()), 0)

            # 2. Normal msg carrying stale reply_to_message.forum_topic_created + rich entities + via_bot.
            rich_text = "Read docs old\nx = 1\nhidden"
            rich_ents = [
                {"type": "text_link", "offset": 5, "length": 4, "url": "https://docs.example/api"},
                {"type": "strikethrough", "offset": 10, "length": 3},
                {"type": "pre", "offset": 14, "length": 5, "language": "python"},
                {"type": "spoiler", "offset": 20, "length": 6},
            ]
            upd_rich = self._msg(
                rich_text,
                thread_id=tid,
                extra={
                    "entities": rich_ents,
                    "via_bot": {"id": 888, "is_bot": True, "first_name": "Inline", "username": "inlinehelper"},
                    "reply_to_message": {
                        "message_id": tid,
                        "message_thread_id": tid,
                        "date": int(time.time()),
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "forum_topic_created": {"name": "OrigTopic", "icon_color": 7322096},
                    },
                },
            )
            rich_mid = upd_rich["message"]["message_id"]
            self.tg_mock.push_update(upd_rich)
            await self._wait_until(lambda: len(_inv69()) == 1)
            self.assertEqual(bridge.store.get_topic(tid)["label"], "PaperSnowflake")
            p1 = _inv69()[0]["prompt"]
            self.assertIn('[Topic was renamed to "PaperSnowflake"]', p1)
            self.assertIn("[Topic was closed]", p1)
            self.assertIn("[Topic was reopened]", p1)
            self.assertIn("[Sent via inline bot Inline (@inlinehelper, bot)]", p1)
            self.assertIn("[docs](https://docs.example/api)", p1)
            self.assertIn("~~old~~", p1)
            self.assertIn("```python\nx = 1\n```", p1)
            self.assertIn("||hidden||", p1)

            # 3. external_reply + quote with entities
            self.tg_mock.push_update(
                self._msg(
                    "Thoughts on this cross post?",
                    thread_id=tid,
                    extra={
                        "external_reply": {
                            "origin": {
                                "type": "channel",
                                "date": 1764684840,
                                "chat": {
                                    "id": -100555,
                                    "type": "channel",
                                    "title": "Cross Channel",
                                    "username": "crossch",
                                },
                                "message_id": 88,
                            },
                            "chat": {
                                "id": -100555,
                                "type": "channel",
                                "title": "Cross Channel",
                                "username": "crossch",
                            },
                            "message_id": 88,
                            "location": {"latitude": 32.1, "longitude": 34.8},
                            "link_preview_options": {"url": "https://cross.dev/88"},
                        },
                        "quote": {
                            "text": "cross quote",
                            "position": 0,
                            "entities": [
                                {"type": "text_link", "offset": 6, "length": 5, "url": "https://q.dev"}
                            ],
                        },
                    },
                )
            )
            await self._wait_until(lambda: len(_inv69()) == 2)
            p2 = _inv69()[1]["prompt"]
            self.assertIn("User is replying to an external message from channel Cross Channel (@crossch) #88", p2)
            self.assertIn('"cross [quote](https://q.dev)"', p2)
            self.assertIn("[Location: 32.100000, 34.800000]", p2)
            self.assertIn("[Link preview URL: https://cross.dev/88]", p2)

            # 4. Non-file messages (venue, contact, checklist, poll + poll_answer, pinned_message)
            upd_venue = self._msg(
                None,
                thread_id=tid,
                extra={
                    "venue": {
                        "location": {"latitude": 32.08, "longitude": 34.78},
                        "title": "Dizengoff Center",
                        "address": "Tel Aviv",
                        "google_place_id": "gp99",
                    },
                    "location": {"latitude": 32.08, "longitude": 34.78},
                },
            )
            venue_mid = upd_venue["message"]["message_id"]
            self.tg_mock.push_update(upd_venue)
            await self._wait_until(lambda: len(_inv69()) == 3)
            self.assertEqual((bridge.store.get_message_ref(venue_mid) or {}).get("kind"), "venue")
            p3 = _inv69()[2]["prompt"]
            self.assertIn("Dizengoff Center", p3)
            self.assertIn("google_place_id: gp99", p3)

            self.tg_mock.push_update(
                self._msg(
                    None,
                    thread_id=tid,
                    extra={
                        "contact": {
                            "phone_number": "+972500001",
                            "first_name": "Avi",
                            "last_name": "Cohen",
                            "user_id": 222,
                        },
                        "checklist": {
                            "title": "Pre-flight",
                            "tasks": [{"id": 1, "text": "Verify build"}],
                        },
                        "poll": {
                            "id": "poll-e2e-1",
                            "question": "Deploy now?",
                            "options": [
                                {"text": "Go", "voter_count": 0, "persistent_id": "opt_go"},
                                {"text": "Wait", "voter_count": 1, "persistent_id": "opt_wait"},
                            ],
                            "total_voter_count": 1,
                            "is_closed": False,
                            "is_anonymous": False,
                            "type": "regular",
                            "allows_multiple_answers": False,
                            "allows_revoting": False,
                            "members_only": False,
                        },
                    },
                )
            )
            await self._wait_until(lambda: len(_inv69()) == 4)
            p4 = _inv69()[3]["prompt"]
            self.assertIn("[Contact: Avi Cohen, +972500001, user_id=222]", p4)
            self.assertIn("[Checklist: Pre-flight", p4)
            self.assertIn("- [ ] (#1) Verify build]", p4)
            self.assertIn("[Poll (non-anonymous): Deploy now?", p4)

            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "poll_answer": {
                        "poll_id": "poll-e2e-1",
                        "user": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "option_ids": [1],
                        "option_persistent_ids": ["opt_wait"],
                    },
                }
            )
            await self._wait_until(lambda: len(_inv69()) == 5)
            self.assertEqual(_inv69()[4]["prompt"], '[User voted in poll "Deploy now?": Wait]')

            self.tg_mock.push_update(
                self._msg(
                    None,
                    thread_id=tid,
                    extra={
                        "pinned_message": {
                            "message_id": rich_mid,
                            "date": int(time.time()),
                            "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                            "text": "Pin body",
                        }
                    },
                )
            )
            await self._wait_until(lambda: len(_inv69()) == 6)
            self.assertIn(f"[User pinned message #{rich_mid}: Pin body]", _inv69()[5]["prompt"])

            # 5. Sticker, video_note, audio & spoiler photo metadata saved cleanly
            self.tg_mock.files["fstk"] = ("stickers/rocket.webp", b"WEBP")
            self.tg_mock.files["fvn"] = ("video_notes/round.mp4", b"MP4")
            self.tg_mock.files["faud"] = ("audio/song.mp3", b"ID3")
            self.tg_mock.files["fpho"] = ("photos/spoil.jpg", b"JPG")
            self.tg_mock.push_update(
                self._msg(
                    None,
                    thread_id=tid,
                    extra={
                        "sticker": {
                            "file_id": "fstk",
                            "file_unique_id": "ustk",
                            "type": "regular",
                            "width": 512,
                            "height": 512,
                            "is_animated": False,
                            "is_video": False,
                            "emoji": "🚀",
                            "set_name": "LaunchSet",
                        },
                        "video_note": {
                            "file_id": "fvn",
                            "file_unique_id": "uvn",
                            "length": 384,
                            "duration": 12,
                        },
                        "audio": {
                            "file_id": "faud",
                            "file_unique_id": "uaud",
                            "file_name": "song.mp3",
                            "performer": "Artist",
                            "title": "Track",
                            "duration": 125,
                        },
                        "photo": [
                            {"file_id": "fpho", "file_unique_id": "upho", "width": 1024, "height": 768, "file_size": 999}
                        ],
                        "has_media_spoiler": True,
                    },
                )
            )
            await self._wait_until(lambda: len(_inv69()) == 7)
            p5 = _inv69()[6]["prompt"]
            self.assertIn("sticker, emoji: 🚀, set: LaunchSet", p5)
            self.assertIn("video note, 12s, 384x384", p5)
            self.assertIn("audio: Artist - Track, 2m 5s", p5)
            self.assertIn("photo, 1024x768, spoiler", p5)

            # 6. Edited message preserves edit_date + text_link; live-location tick stays silent
            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": rich_mid,
                        "message_thread_id": tid,
                        "date": int(time.time()),
                        "edit_date": 1764685800,
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "text": "Edited docs",
                        "entities": [
                            {"type": "text_link", "offset": 7, "length": 4, "url": "https://edited.dev"}
                        ],
                    },
                }
            )
            await self._wait_until(lambda: len(_inv69()) == 8)
            p6 = _inv69()[7]["prompt"]
            self.assertIn("User edited their previous message", p6)
            self.assertIn(", edited ", p6)
            self.assertIn("Edited [docs](https://edited.dev)", p6)

            live_upd = self._msg(
                None,
                thread_id=tid,
                extra={"location": {"latitude": 32.0, "longitude": 34.0, "live_period": 300}},
            )
            live_mid = live_upd["message"]["message_id"]
            self.tg_mock.push_update(live_upd)
            await self._wait_until(lambda: len(_inv69()) == 9)
            self.assertIn("[Live location: 32.000000, 34.000000", _inv69()[8]["prompt"])

            self.tg_mock.push_update(
                {
                    "update_id": self._next_update_id(),
                    "edited_message": {
                        "message_id": live_mid,
                        "message_thread_id": tid,
                        "date": int(time.time()),
                        "edit_date": int(time.time()) + 15,
                        "from": {"id": 11111, "is_bot": False, "first_name": "User"},
                        "chat": {"id": -10022222, "type": "supergroup", "is_forum": True},
                        "location": {"latitude": 32.005, "longitude": 34.005, "live_period": 285},
                    },
                }
            )
            await self._wait_until(
                lambda: "32.005000" in ((bridge.store.get_message_ref(live_mid) or {}).get("preview") or "")
            )
            await asyncio.sleep(0.15)
            self.assertEqual(len(_inv69()), 9)
        finally:
            await bridge.stop()
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass


if __name__ == "__main__":
    unittest.main()
