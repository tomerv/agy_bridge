"""Persistent `agy acp` (Agent Client Protocol) JSON-RPC 2.0 stdio client."""

from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import time
from collections import deque
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

from agy_runner import (
    STREAM_BUFFER_LIMIT,
    AgyTurnResult,
    TurnProgressTracker,
    _build_child_env,
    _format_timeout_seconds,
    binary_fingerprint as _binary_fingerprint,
)
from formatters import (
    AcpStatusInfo,
    extract_inline_runtime_error,
    is_stale_model_error_text,
)
from trace_log import TraceLogger, preview_text

LOGGER = logging.getLogger("agy-bridge.acp")


def _format_exc(exc: BaseException) -> str:
    msg = str(exc).strip()
    if msg:
        return msg
    cause = exc.__cause__
    if cause is not None:
        cause_msg = str(cause).strip()
        if cause_msg:
            return f"{type(exc).__name__}: {cause_msg}"
    return type(exc).__name__


class AcpError(RuntimeError):
    """JSON-RPC or protocol error returned by `agy acp`."""


class AcpProcessError(AcpError):
    """Raised when the `agy acp` subprocess exits or fails to start."""


class AcpActiveRun:
    """Handle to an in-flight ACP turn enabling immediate interruption."""

    def __init__(self, cancel_fn: Callable[[], None]) -> None:
        self._cancel_fn = cancel_fn
        self.cancelled = False

    def cancel(self) -> None:
        if self.cancelled:
            return
        self.cancelled = True
        self._cancel_fn()


class AcpClient:
    """Manages one shared persistent `agy acp` process across all bridge topics."""

    def __init__(
        self,
        agy_bin: str = "/home/agy/.local/bin/agy",
        extra_args: list[str] | None = None,
        sock_path: Path | None = None,
        idle_timeout: float = 0.0,
        trace: TraceLogger | None = None,
        on_stale_model_update: Callable[[], Awaitable[bool]] | None = None,
    ) -> None:
        self.agy_bin = agy_bin
        self.extra_args = list(extra_args or [])
        self.sock_path = sock_path
        self.idle_timeout = max(0.0, float(idle_timeout))
        self._trace = trace
        self._on_stale_model_update = on_stale_model_update

        self._proc: asyncio.subprocess.Process | None = None
        self._init_lock = asyncio.Lock()
        self._write_lock = asyncio.Lock()
        self._next_id = 1
        self._pending_rpcs: dict[int, asyncio.Future[Any]] = {}
        self._session_queues: dict[str, asyncio.Queue[tuple[str, Any]]] = {}
        self._sessions: dict[str, dict[str, Any]] = {}
        self._stderr_lines: deque[str] = deque(maxlen=40)
        self._reader_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        self._active_turns = 0
        self._idle_task: asyncio.Task[None] | None = None
        self._cancel_tasks: set[asyncio.Task[None]] = set()
        self._started_bin_fp: tuple[int, int, int, int] | None = None
        self._started_version: str | None = None
        self._started_at: float | None = None
        self._recycle_when_idle = False

    def _trace_event(
        self,
        event: str,
        *,
        tid: int | None = None,
        sid: str | None = None,
        **fields: Any,
    ) -> None:
        if self._trace is not None:
            self._trace.log("acp", event, tid=tid, sid=sid, **fields)

    @property
    def is_running(self) -> bool:
        proc = self._proc
        if proc is None or proc.returncode is not None:
            return False
        try:
            if (
                os.waitid(
                    os.P_PID, proc.pid, os.WEXITED | os.WNOHANG | os.WNOWAIT
                )
                is not None
            ):
                return False
        except ChildProcessError:
            return False
        except (AttributeError, OSError):
            pass
        return True

    def status_snapshot(self) -> AcpStatusInfo:
        """Return a synchronous snapshot of the shared `agy acp` process status."""
        if not self.is_running:
            return AcpStatusInfo(enabled=True, running=False)
        uptime_s = (
            max(0.0, time.monotonic() - self._started_at)
            if self._started_at is not None
            else None
        )
        return AcpStatusInfo(
            enabled=True,
            running=True,
            version=self._started_version,
            uptime_seconds=uptime_s,
            pid=self._proc.pid if self._proc is not None else None,
            sessions=len(self._sessions),
            active_turns=self._active_turns,
            binary_updated=self.is_binary_updated(),
            recycle_pending=self._recycle_when_idle,
        )
    def is_binary_updated(self) -> bool:
        """Return True if the `agy` binary on disk changed since `agy acp` started."""
        if not self.is_running or self._started_bin_fp is None:
            return False
        current_fp = _binary_fingerprint(self.agy_bin)
        return current_fp is not None and current_fp != self._started_bin_fp

    async def recycle_if_stale(self, *, reason: str = "binary_updated") -> bool:
        """Stop an idle `agy acp` process if its binary updated or recycle was requested."""
        async with self._init_lock:
            if not self.is_running:
                self._recycle_when_idle = False
                return False
            if not (self._recycle_when_idle or self.is_binary_updated()):
                return False
            if self._active_turns > 0:
                self._recycle_when_idle = True
                return False
            pid = self._proc.pid if self._proc is not None else None
            self._recycle_when_idle = False
            LOGGER.info("Recycling shared agy acp process (reason=%s, pid=%s)", reason, pid)
            self._trace_event("acp_recycle", reason=reason, pid=pid)
            await self.stop()
            return True

    async def _prepare_stale_model_recycle(
        self,
        *,
        reason: str,
        thread_id: int,
        session_id: str | None,
        error_msg: str,
        proc_before: asyncio.subprocess.Process | None = None,
        on_progress: Callable[[str], Awaitable[None]] | None = None,
    ) -> bool:
        """Optionally run `agy update` (unlocked) then stop idle-to-others `agy acp`."""
        async with self._init_lock:
            can_retry = self._active_turns == 1
            already_updated = self.is_binary_updated()
            if not can_retry:
                self._recycle_when_idle = True
                return False

        if not already_updated and self._on_stale_model_update is not None:
            if on_progress is not None:
                await on_progress("⬆️ Checking for agy updates...")
            try:
                await self._on_stale_model_update()
            except Exception as exc:
                LOGGER.warning("agy update attempt before ACP recycle failed: %s", exc)

        async with self._init_lock:
            if self._active_turns != 1:
                self._recycle_when_idle = True
                return False
            pid = self._proc.pid if self._proc is not None else None
            self._recycle_when_idle = False
            LOGGER.warning(
                "Stale model error during ACP (%s: %s); recycling agy acp pid=%s",
                reason,
                error_msg,
                pid,
            )
            self._trace_event(
                "acp_recycle",
                reason=reason,
                tid=thread_id,
                sid=session_id,
                pid=pid,
                error=error_msg,
            )
            should_stop = (
                self.is_running
                if proc_before is None
                else (self._proc is proc_before and self.is_running)
            )
            if should_stop:
                await self.stop()
            return True

    async def ensure_started(self) -> None:
        """Start `agy acp` and perform JSON-RPC `initialize` if not already running."""
        async with self._init_lock:
            if self.is_running:
                return
            old_proc = self._proc
            self._proc = None
            self._started_bin_fp = None
            self._started_version = None
            self._started_at = None
            self._sessions.clear()
            await self._cleanup_dead_tasks()
            if old_proc is not None and old_proc.returncode is None:
                try:
                    await asyncio.wait_for(old_proc.wait(), timeout=2.0)
                except (asyncio.TimeoutError, ProcessLookupError, OSError):
                    pass

            bin_fp = _binary_fingerprint(self.agy_bin)
            cmd = [self.agy_bin, "acp", *self.extra_args]
            env = _build_child_env(sock_path=self.sock_path, strip_topic_env=True)
            start_t0 = time.monotonic()
            self._trace_event("acp_start_begin")
            LOGGER.info("Starting shared agy acp process: %s", " ".join(cmd))
            try:
                proc = await asyncio.create_subprocess_exec(
                    *cmd,
                    env=env,
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    limit=STREAM_BUFFER_LIMIT,
                    start_new_session=True,
                )
            except OSError as exc:
                raise AcpProcessError(f"Failed to start agy acp: {_format_exc(exc)}") from exc

            self._proc = proc
            self._started_bin_fp = bin_fp
            self._recycle_when_idle = False
            self._stderr_lines.clear()
            self._sessions.clear()
            self._reader_task = asyncio.create_task(self._reader_loop(proc))
            self._stderr_task = asyncio.create_task(self._stderr_loop(proc))

            try:
                init_res = await self._request(
                    "initialize",
                    {
                        "protocolVersion": 1,
                        "clientCapabilities": {},
                        "clientInfo": {"name": "agy-bridge", "version": "1.0"},
                    },
                    timeout=30.0,
                )
                agent_info = (
                    init_res.get("agentInfo") if isinstance(init_res, dict) else None
                )
                raw_ver = (
                    agent_info.get("version") if isinstance(agent_info, dict) else None
                )
                ver = str(raw_ver or "").strip() if raw_ver else ""
                self._started_version = ver or None
                self._started_at = time.monotonic()
                self._trace_event(
                    "acp_start_ready",
                    pid=proc.pid,
                    version=self._started_version,
                    elapsed_ms=round((time.monotonic() - start_t0) * 1000, 1),
                )
            except asyncio.CancelledError:
                await self.stop()
                raise
            except Exception as exc:
                await self.stop()
                if isinstance(exc, AcpProcessError):
                    raise
                raise AcpProcessError(f"agy acp initialize failed: {_format_exc(exc)}") from exc

    async def _cleanup_dead_tasks(self) -> None:
        for task_attr in ("_reader_task", "_stderr_task"):
            task = getattr(self, task_attr)
            if task is not None and not task.done():
                task.cancel()
                try:
                    await task
                except asyncio.CancelledError:
                    pass
            setattr(self, task_attr, None)

    async def _send_json(self, payload: dict[str, Any]) -> None:
        proc = self._proc
        if proc is None or proc.returncode is not None or proc.stdin is None:
            raise AcpProcessError("agy acp process is not running")
        line = (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")
        async with self._write_lock:
            if self._proc is not proc or proc.returncode is not None or proc.stdin is None:
                raise AcpProcessError("agy acp process exited before write")
            try:
                proc.stdin.write(line)
                await proc.stdin.drain()
            except (BrokenPipeError, ConnectionResetError, OSError) as exc:
                raise AcpProcessError(
                    f"Failed writing to agy acp stdin: {_format_exc(exc)}"
                ) from exc

    async def _request(
        self,
        method: str,
        params: dict[str, Any],
        timeout: float | None = 60.0,
    ) -> Any:
        loop = asyncio.get_running_loop()
        req_id = self._next_id
        self._next_id += 1
        fut: asyncio.Future[Any] = loop.create_future()
        self._pending_rpcs[req_id] = fut
        try:
            await self._send_json(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "method": method,
                    "params": params,
                }
            )
            if timeout is not None:
                try:
                    return await asyncio.wait_for(fut, timeout=timeout)
                except asyncio.TimeoutError as exc:
                    raise TimeoutError(
                        f"ACP {method} timed out after {_format_timeout_seconds(timeout)}"
                    ) from exc
            return await fut
        finally:
            self._pending_rpcs.pop(req_id, None)

    async def _notify(self, method: str, params: dict[str, Any]) -> None:
        if not self.is_running:
            return
        await self._send_json(
            {
                "jsonrpc": "2.0",
                "method": method,
                "params": params,
            }
        )

    async def _stderr_loop(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stderr is not None
        try:
            while True:
                raw = await proc.stderr.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", errors="replace").rstrip()
                if line:
                    self._stderr_lines.append(line)
                    LOGGER.debug("acp stderr: %s", line)
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            LOGGER.debug("acp stderr reader stopped: %s", exc)

    async def _reader_loop(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stdout is not None
        exit_detail = "agy acp stdout closed"
        cancelled = False
        try:
            while True:
                raw = await proc.stdout.readline()
                if not raw:
                    break
                line = raw.decode("utf-8", errors="replace").strip()
                if not line:
                    continue
                try:
                    msg = json.loads(line)
                except json.JSONDecodeError:
                    LOGGER.debug("Non-JSON stdout from agy acp: %s", line[:200])
                    continue
                if not isinstance(msg, dict):
                    continue

                if "id" in msg and "method" in msg:
                    LOGGER.debug("Unhandled server request from agy acp: %s", msg.get("method"))
                    try:
                        await self._send_json(
                            {
                                "jsonrpc": "2.0",
                                "id": msg["id"],
                                "error": {
                                    "code": -32601,
                                    "message": f"Method not implemented: {msg.get('method')}",
                                },
                            }
                        )
                    except AcpProcessError:
                        pass
                    continue

                if "id" in msg:
                    req_id = msg["id"]
                    fut = self._pending_rpcs.pop(req_id, None)
                    if fut is not None and not fut.done():
                        if "error" in msg and msg["error"] is not None:
                            err = msg["error"]
                            err_msg = (
                                str(err.get("message") or err)
                                if isinstance(err, dict)
                                else str(err)
                            )
                            fut.set_exception(AcpError(err_msg))
                        else:
                            fut.set_result(msg.get("result"))
                    continue

                if msg.get("method") == "session/update":
                    params = msg.get("params")
                    if not isinstance(params, dict):
                        continue
                    sid = params.get("sessionId")
                    if not isinstance(sid, str) or not sid:
                        continue
                    update = params.get("update")
                    if not isinstance(update, dict):
                        update = params
                    q = self._session_queues.get(sid)
                    if q is not None:
                        q.put_nowait(("update", update))
                    else:
                        ukind = str(update.get("sessionUpdate") or "")
                        extra: dict[str, Any] = {}
                        if ukind == "usage_update":
                            extra["used"] = update.get("used")
                            extra["size"] = update.get("size")
                        self._trace_event(
                            "stream_update",
                            sid=sid,
                            update_kind=ukind,
                            active_turn=False,
                            **extra,
                        )
        except asyncio.CancelledError:
            cancelled = True
            raise
        except Exception as exc:
            err_text = _format_exc(exc)
            exit_detail = f"agy acp reader error: {err_text}"
            LOGGER.warning("agy acp stdout reader error: %s", err_text)
        finally:
            if self._proc is proc:
                if not cancelled and proc.returncode is None:
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=2.0)
                    except Exception:
                        pass
                tail = " | ".join(list(self._stderr_lines)[-5:]).strip()
                rc = proc.returncode
                detail = f"agy acp exited ({rc})" if rc is not None else exit_detail
                if tail:
                    detail = f"{detail}: {tail}"
                self._trace_event("acp_eof", rc=rc, detail=detail)
                err = AcpProcessError(detail)
                self._proc = None
                self._started_bin_fp = None
                self._started_version = None
                self._started_at = None
                self._sessions.clear()
                for fut in list(self._pending_rpcs.values()):
                    if not fut.done():
                        fut.set_exception(err)
                self._pending_rpcs.clear()
                for q in list(self._session_queues.values()):
                    q.put_nowait(("eof", err))

    async def close_session(self, session_id: str | None) -> None:
        """Close an in-memory ACP session so subsequent turns reload cleanly."""
        if not session_id:
            return
        existed = self._sessions.pop(session_id, None)
        if existed is None or not self.is_running:
            return
        try:
            await self._request("session/close", {"sessionId": session_id}, timeout=10.0)
        except Exception as exc:
            LOGGER.debug("Best-effort session/close for %s failed: %s", session_id, exc)

    async def stop(self) -> None:
        """Terminate the shared `agy acp` subprocess cleanly."""
        if self._idle_task is not None and not self._idle_task.done():
            self._idle_task.cancel()
            try:
                await self._idle_task
            except asyncio.CancelledError:
                pass
        self._idle_task = None

        for task in list(self._cancel_tasks):
            if not task.done():
                task.cancel()
        self._cancel_tasks.clear()

        self._sessions.clear()
        self._started_bin_fp = None
        self._started_version = None
        self._started_at = None
        proc = self._proc
        self._proc = None

        if proc is not None and proc.returncode is None:
            self._trace_event("acp_stop", pid=proc.pid)
            if proc.stdin is not None and not proc.stdin.is_closing():
                try:
                    proc.stdin.close()
                except Exception:
                    pass
            try:
                proc.terminate()
            except ProcessLookupError:
                pass
            try:
                await asyncio.wait_for(proc.wait(), timeout=3.0)
            except asyncio.TimeoutError:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(proc.wait(), timeout=2.0)
                except asyncio.TimeoutError:
                    pass

        await self._cleanup_dead_tasks()

        err = AcpProcessError("agy acp stopped")
        for fut in list(self._pending_rpcs.values()):
            if not fut.done():
                fut.set_exception(err)
        self._pending_rpcs.clear()

    def _schedule_idle_stop(self) -> None:
        if self.idle_timeout <= 0 or self._active_turns > 0:
            return
        if self._idle_task is not None and not self._idle_task.done():
            self._idle_task.cancel()

        async def _idle_waiter() -> None:
            try:
                await asyncio.sleep(self.idle_timeout)
                if self._active_turns == 0 and self.is_running:
                    LOGGER.info("Stopping idle agy acp process after %.1fs", self.idle_timeout)
                    await self.stop()
            except asyncio.CancelledError:
                return

        self._idle_task = asyncio.create_task(_idle_waiter())

    async def _ensure_session(
        self,
        workspace_dir: Path,
        conversation_id: str | None,
    ) -> str:
        ws_str = str(workspace_dir)
        if conversation_id and conversation_id in self._sessions:
            if self._sessions[conversation_id].get("cwd") == ws_str:
                return conversation_id
            await self.close_session(conversation_id)

        if conversation_id:
            try:
                res = await self._request(
                    "session/resume",
                    {
                        "sessionId": conversation_id,
                        "cwd": ws_str,
                        "mcpServers": [],
                    },
                    timeout=30.0,
                )
                sid = str((res or {}).get("sessionId") or conversation_id)
                cur_model = ((res or {}).get("models") or {}).get("currentModelId")
                self._sessions[sid] = {
                    "cwd": ws_str,
                    "model_id": str(cur_model) if cur_model else None,
                }
                return sid
            except AcpProcessError:
                raise
            except AcpError as exc:
                LOGGER.warning(
                    "session/resume failed for %s (%s); starting fresh session",
                    conversation_id,
                    exc,
                )

        res = await self._request(
            "session/new",
            {
                "cwd": ws_str,
                "mcpServers": [],
            },
            timeout=30.0,
        )
        sid = str((res or {}).get("sessionId") or "")
        if not sid:
            raise AcpError("session/new did not return a sessionId")
        cur_model = ((res or {}).get("models") or {}).get("currentModelId")
        self._sessions[sid] = {
            "cwd": ws_str,
            "model_id": str(cur_model) if cur_model else None,
        }
        return sid

    async def run_turn(
        self,
        prompt: str,
        workspace_dir: Path,
        thread_id: int,
        conversation_id: str | None = None,
        model_spec: dict[str, Any] | None = None,
        on_start: Callable[[AcpActiveRun], None] | None = None,
        on_conversation_id: Callable[[str], Awaitable[None]] | None = None,
        on_progress: Callable[[str], Awaitable[None]] | None = None,
        on_mid_turn_text: Callable[[str], Awaitable[None]] | None = None,
        mid_turn_text_idle_seconds: float = 2.5,
        thinking_status: str = "🧠 Thinking...",
    ) -> AgyTurnResult:
        """Execute a single prompt turn via `agy acp` and stream progress."""
        async with self._init_lock:
            if self._idle_task is not None and not self._idle_task.done():
                self._idle_task.cancel()
                self._idle_task = None
            if self.is_running:
                bin_updated = self.is_binary_updated()
                if self._active_turns == 0 and (self._recycle_when_idle or bin_updated):
                    reason = "binary_updated" if bin_updated else "deferred_recycle"
                    pid = self._proc.pid if self._proc is not None else None
                    self._recycle_when_idle = False
                    LOGGER.info(
                        "Recycling shared agy acp process (reason=%s, pid=%s)",
                        reason,
                        pid,
                    )
                    self._trace_event("acp_recycle", reason=reason, tid=thread_id, pid=pid)
                    await self.stop()
                elif bin_updated:
                    self._recycle_when_idle = True
            else:
                self._recycle_when_idle = False
            self._active_turns += 1

        try:
            desired_model = (
                str(model_spec.get("model") or "").strip()
                if isinstance(model_spec, dict)
                else ""
            )
            setup_t0 = time.monotonic()
            self._trace_event(
                "session_setup_begin",
                tid=thread_id,
                sid=conversation_id,
                cold_start=not self.is_running,
                desired_model=desired_model or None,
            )

            for stale_retry in range(2):
                session_id = ""
                restarted_for_stale = False
                for attempt in range(2):
                    proc_before = self._proc
                    try:
                        if not self.is_running and on_progress is not None:
                            await on_progress("🚀 Starting agy service...")
                        await self.ensure_started()
                        proc_before = self._proc
                        session_id = await self._ensure_session(workspace_dir, conversation_id)
                        sess_info = self._sessions.get(session_id, {})
                        if desired_model and sess_info.get("model_id") != desired_model:
                            await self._request(
                                "session/set_model",
                                {"sessionId": session_id, "modelId": desired_model},
                                timeout=30.0,
                            )
                            if session_id in self._sessions:
                                self._sessions[session_id]["model_id"] = desired_model
                        break
                    except AcpProcessError as exc:
                        if attempt == 1:
                            raise
                        LOGGER.warning(
                            "agy acp died during session setup (%s); restarting once", exc
                        )
                        if proc_before is not None and self._proc is proc_before:
                            await self.stop()
                    except AcpError as exc:
                        err_str = _format_exc(exc)
                        if not is_stale_model_error_text(err_str):
                            raise
                        if stale_retry == 0:
                            restarted_for_stale = await self._prepare_stale_model_recycle(
                                reason="stale_model_setup",
                                thread_id=thread_id,
                                session_id=session_id or conversation_id,
                                error_msg=err_str,
                                proc_before=proc_before,
                                on_progress=on_progress,
                            )
                            if restarted_for_stale:
                                break
                        else:
                            async with self._init_lock:
                                self._recycle_when_idle = True
                        raise

                if restarted_for_stale:
                    if on_progress is not None:
                        await on_progress("🔄 Restarting agy service and retrying...")
                    continue

                self._trace_event(
                    "session_setup_ready",
                    tid=thread_id,
                    sid=session_id,
                    elapsed_ms=round((time.monotonic() - setup_t0) * 1000, 1),
                    model=self._sessions.get(session_id, {}).get("model_id"),
                )

                if on_conversation_id is not None:
                    await on_conversation_id(session_id)

                update_queue: asyncio.Queue[tuple[str, Any]] = asyncio.Queue()
                self._session_queues[session_id] = update_queue

                def _cancel_turn() -> None:
                    self._trace_event("prompt_cancel_requested", tid=thread_id, sid=session_id)

                    async def _send_cancel() -> None:
                        try:
                            await self._notify("session/cancel", {"sessionId": session_id})
                        except Exception as exc:
                            LOGGER.debug(
                                "Failed sending session/cancel for %s: %s", session_id, exc
                            )

                    task = asyncio.create_task(_send_cancel())
                    self._cancel_tasks.add(task)
                    task.add_done_callback(self._cancel_tasks.discard)

                run_handle = AcpActiveRun(_cancel_turn)
                if on_start is not None:
                    on_start(run_handle)
                if run_handle.cancelled:
                    self._session_queues.pop(session_id, None)
                    self._trace_event(
                        "prompt_cancelled_pre_dispatch", tid=thread_id, sid=session_id
                    )
                    return AgyTurnResult(
                        conversation_id=session_id,
                        final_text="",
                        status="CANCELLED",
                        duration_seconds=0.0,
                        total_tokens=None,
                        error=None,
                        cancelled=True,
                        exit_code=0,
                        dispatched=False,
                    )

                if on_progress is not None:
                    await on_progress(thinking_status)

                self._trace_event(
                    "prompt_dispatch",
                    tid=thread_id,
                    sid=session_id,
                    prompt_len=len(prompt),
                    thinking_status=thinking_status,
                )
                turn_started_at = time.monotonic()
                prompt_task = asyncio.create_task(
                    self._request(
                        "session/prompt",
                        {
                            "sessionId": session_id,
                            "prompt": [{"type": "text", "text": prompt}],
                        },
                        timeout=None,
                    )
                )

                def _on_prompt_done(t: asyncio.Future[Any]) -> None:
                    self._trace_event(
                        "prompt_rpc_returned",
                        tid=thread_id,
                        sid=session_id,
                        elapsed_ms=round((time.monotonic() - turn_started_at) * 1000, 1),
                        cancelled=t.cancelled(),
                        has_error=bool(not t.cancelled() and t.exception()),
                    )
                    update_queue.put_nowait(("done", None))

                prompt_task.add_done_callback(_on_prompt_done)

                tracker = TurnProgressTracker(thinking_status=thinking_status)
                tool_names: dict[str, str] = {}
                flush_lock = asyncio.Lock()
                idle_flush_task: asyncio.Task[None] | None = None
                had_tool_activity = False

                def _cancel_idle_flush() -> None:
                    nonlocal idle_flush_task
                    cur_task = asyncio.current_task()
                    if (
                        idle_flush_task is not None
                        and not idle_flush_task.done()
                        and idle_flush_task is not cur_task
                    ):
                        idle_flush_task.cancel()
                    idle_flush_task = None

                async def _flush_mid_turn_text(reason: str) -> None:
                    _cancel_idle_flush()
                    if on_mid_turn_text is None or run_handle.cancelled:
                        return
                    async with flush_lock:
                        msg = tracker.pop_mid_turn_text()
                        if msg:
                            self._trace_event(
                                "mid_turn_flush",
                                tid=thread_id,
                                sid=session_id,
                                reason=reason,
                                chars=len(msg),
                                preview=preview_text(msg, 100),
                            )
                            await on_mid_turn_text(msg)

                def _schedule_idle_flush() -> None:
                    nonlocal idle_flush_task
                    if (
                        on_mid_turn_text is None
                        or mid_turn_text_idle_seconds <= 0
                        or tracker.ask_question_active
                    ):
                        return
                    _cancel_idle_flush()
                    self._trace_event(
                        "mid_turn_idle_armed",
                        tid=thread_id,
                        sid=session_id,
                        delay_s=mid_turn_text_idle_seconds,
                    )

                    async def _wait_and_flush() -> None:
                        try:
                            await asyncio.sleep(mid_turn_text_idle_seconds)
                        except asyncio.CancelledError:
                            return
                        self._trace_event(
                            "mid_turn_idle_fired", tid=thread_id, sid=session_id
                        )
                        await _flush_mid_turn_text("idle")

                    idle_flush_task = asyncio.create_task(_wait_and_flush())

                async def _handle_update(u: dict[str, Any]) -> None:
                    nonlocal had_tool_activity
                    kind = str(u.get("sessionUpdate") or "")
                    progress_msg: str | None = None
                    if kind == "agent_thought_chunk":
                        content = u.get("content") or {}
                        delta = content.get("text") if isinstance(content, dict) else None
                        if isinstance(delta, str) and delta:
                            _cancel_idle_flush()
                            await _flush_mid_turn_text("thought")
                            progress_msg = tracker.on_thought_chunk(delta)
                            self._trace_event(
                                "stream_update",
                                tid=thread_id,
                                sid=session_id,
                                update_kind="agent_thought_chunk",
                                chars=len(delta),
                                preview=preview_text(delta, 80),
                            )
                    elif kind in ("tool_call", "tool_call_update"):
                        had_tool_activity = True
                        tc_id = str(u.get("toolCallId") or "")
                        raw_name = u.get("name")
                        if isinstance(raw_name, str) and raw_name:
                            tname = raw_name
                            if tc_id:
                                tool_names[tc_id] = tname
                        else:
                            tname = tool_names.get(tc_id, "")
                        _cancel_idle_flush()
                        if tname != "ask_question":
                            await _flush_mid_turn_text("tool")
                        tstatus = str(u.get("status") or "").lower()
                        targs: dict[str, Any] = {}
                        if isinstance(u.get("args"), dict):
                            targs = u["args"]
                        elif isinstance(u.get("rawInput"), dict):
                            targs = u["rawInput"]
                        progress_msg = tracker.on_tool_event(
                            {"tool_name": tname, "tool_info": {"parameters": targs}},
                            tool_name=tname,
                            args=targs,
                            tool_id=tc_id,
                            is_done=tstatus in ("completed", "failed"),
                            is_failed=tstatus == "failed",
                        )
                        self._trace_event(
                            "stream_update",
                            tid=thread_id,
                            sid=session_id,
                            update_kind=kind,
                            tool=tname,
                            tool_id=tc_id,
                            status=tstatus,
                            progress_emitted=bool(progress_msg),
                        )
                    elif kind == "agent_message_chunk":
                        content = u.get("content") or {}
                        delta = content.get("text") if isinstance(content, dict) else None
                        if isinstance(delta, str) and delta:
                            progress_msg = tracker.on_text_delta(delta)
                            self._trace_event(
                                "stream_update",
                                tid=thread_id,
                                sid=session_id,
                                update_kind="agent_message_chunk",
                                chars=len(delta),
                                chunk_idx=tracker.response_chunk_count,
                                preview=preview_text(delta, 100),
                            )
                            _schedule_idle_flush()
                    else:
                        extra: dict[str, Any] = {}
                        if kind == "usage_update":
                            extra["used"] = u.get("used")
                            extra["size"] = u.get("size")
                        self._trace_event(
                            "stream_update",
                            tid=thread_id,
                            sid=session_id,
                            update_kind=kind,
                            **extra,
                        )

                    if progress_msg and on_progress is not None:
                        await on_progress(progress_msg)

                error_msg: str | None = None
                res: dict[str, Any] = {}
                try:
                    while True:
                        ev_kind, ev_payload = await update_queue.get()
                        if ev_kind == "update":
                            await _handle_update(ev_payload)
                            continue
                        # "done" or "eof": drain any updates that arrived earlier.
                        while not update_queue.empty():
                            rem_kind, rem_payload = update_queue.get_nowait()
                            if rem_kind == "update":
                                await _handle_update(rem_payload)
                        break

                    try:
                        raw_res = await prompt_task
                        if isinstance(raw_res, dict):
                            res = raw_res
                    except AcpError as exc:
                        error_msg = _format_exc(exc)
                finally:
                    pending_idle = idle_flush_task
                    _cancel_idle_flush()
                    if pending_idle is not None:
                        try:
                            await pending_idle
                        except asyncio.CancelledError:
                            pass
                    async with flush_lock:
                        pass
                    self._session_queues.pop(session_id, None)
                    if not prompt_task.done():
                        prompt_task.cancel()
                        try:
                            await prompt_task
                        except (asyncio.CancelledError, AcpError):
                            pass

                elapsed = time.monotonic() - turn_started_at
                stop_reason = str(res.get("stopReason") or "")
                usage = res.get("usage") if isinstance(res.get("usage"), dict) else {}
                total_tokens: int | None = None
                if usage and usage.get("totalTokens") is not None:
                    try:
                        total_tokens = int(usage["totalTokens"])
                    except (TypeError, ValueError):
                        pass

                final_text = tracker.final_text()
                inline_err = extract_inline_runtime_error(
                    final_text,
                    delivered_mid_turn_count=tracker.delivered_mid_turn_count,
                )
                if not error_msg and inline_err is not None:
                    error_msg = inline_err
                    final_text = ""

                if (
                    error_msg
                    and is_stale_model_error_text(error_msg)
                    and not run_handle.cancelled
                ):
                    if (
                        stale_retry == 0
                        and not had_tool_activity
                        and tracker.delivered_mid_turn_count == 0
                    ):
                        should_retry_stale = await self._prepare_stale_model_recycle(
                            reason="stale_model_prompt",
                            thread_id=thread_id,
                            session_id=session_id,
                            error_msg=error_msg,
                            on_progress=on_progress,
                        )
                        if should_retry_stale:
                            if on_progress is not None:
                                await on_progress("🔄 Restarting agy service and retrying...")
                            continue
                    else:
                        async with self._init_lock:
                            self._recycle_when_idle = True

                if run_handle.cancelled or stop_reason == "cancelled":
                    status = "CANCELLED"
                elif error_msg:
                    status = "ERROR"
                elif stop_reason == "end_turn" or not stop_reason:
                    status = "SUCCESS"
                else:
                    status = stop_reason.upper()

                self._trace_event(
                    "prompt_done",
                    tid=thread_id,
                    sid=session_id,
                    stop_reason=stop_reason,
                    status=status,
                    elapsed_ms=round(elapsed * 1000, 1),
                    total_tokens=total_tokens,
                    final_len=len(final_text),
                    mid_turn_count=tracker.delivered_mid_turn_count,
                    has_questions=bool(tracker.pending_questions),
                    error=error_msg,
                )

                return AgyTurnResult(
                    conversation_id=session_id,
                    final_text=final_text,
                    status=status,
                    duration_seconds=elapsed,
                    total_tokens=total_tokens,
                    error=error_msg,
                    cancelled=run_handle.cancelled or status == "CANCELLED",
                    exit_code=0 if not error_msg else 1,
                    pending_questions=tracker.pending_questions,
                    delivered_mid_turn_count=tracker.delivered_mid_turn_count,
                )
        finally:
            self._active_turns = max(0, self._active_turns - 1)
            if self._active_turns == 0 and self.is_running:
                if self.is_binary_updated():
                    await self.recycle_if_stale(reason="binary_updated_post_turn")
                elif self._recycle_when_idle:
                    await self.recycle_if_stale(reason="deferred_recycle_post_turn")
            self._schedule_idle_stop()

        raise AssertionError("unreachable stale retry loop exit")
