"""Focused unit tests for bridge.py and questions.py helpers."""

from __future__ import annotations

import asyncio
import json
import sys
import tempfile
import time
import unittest
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from telegram.error import BadRequest, RetryAfter, TelegramError

BRIDGE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BRIDGE_DIR))
TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))
from _test_logging import configure_test_logging  # noqa: E402

configure_test_logging()

from agy_bridge.agy.acp import AcpError  # noqa: E402
from agy_bridge.agy.runner import AgyTurnResult, AgyUpdateResult  # noqa: E402
from agy_bridge.core.app import (  # noqa: E402
    MAX_AUTO_RESUME_ATTEMPTS,
    AgyBridge,
    QueueItem,
    TopicQueue,
    TopicState,
    _render_prompt_from_parts,
    _TurnStatusUpdater,
    parse_quota_exceeded,
)
from agy_bridge.core.config import DEFAULT_MODELS_CONFIG, BridgeConfig  # noqa: E402
from agy_bridge.core.workspace import GENERAL_THREAD_ID  # noqa: E402
from agy_bridge.telegram.commands import collect_disk_usage  # noqa: E402
from agy_bridge.telegram.questions import (  # noqa: E402
    PendingQuestion,
    QuestionStore,
    format_question_answer,
)
from agy_bridge.telegram.helpers import clear_retry_cooldown, remaining_retry_wait  # noqa: E402


class TopicQueueTest(unittest.IsolatedAsyncioTestCase):
    async def test_drain_leading_prompts_stops_at_control_and_clear_empties(self) -> None:
        q = TopicQueue()
        p1 = QueueItem(kind="prompt", thread_id=1, text="one")
        p2 = QueueItem(kind="prompt", thread_id=1, text="two")
        ctrl = QueueItem(kind="new", thread_id=1)
        p3 = QueueItem(kind="prompt", thread_id=1, text="three")

        for item in (p1, p2, ctrl, p3):
            await q.put(item)
        self.assertEqual(q.qsize(), 4)
        self.assertFalse(q.empty())

        first = await q.get()
        self.assertIs(first, p1)

        drained = q.drain_leading_prompts()
        self.assertEqual(drained, [p2])
        self.assertEqual(q.qsize(), 2)

        nxt = await q.get()
        self.assertIs(nxt, ctrl)
        self.assertEqual(q.clear(), 1)
        self.assertTrue(q.empty())
        self.assertEqual(q.qsize(), 0)

    async def test_has_kind_and_put_before_compact_preserve_fifo_prompts(self) -> None:
        q = TopicQueue()
        p1 = QueueItem(kind="prompt", thread_id=1, text="p1")
        cmp = QueueItem(kind="compact", thread_id=1)
        p2 = QueueItem(kind="prompt", thread_id=1, text="p2", steered=True)
        p3 = QueueItem(kind="prompt", thread_id=1, text="p3", steered=True)

        await q.put(p1)
        await q.put(cmp)
        self.assertTrue(q.has_kind("compact"))
        self.assertFalse(q.has_kind("new"))

        await q.put_before_compact(p2)
        await q.put_before_compact(p3)

        first = await q.get()
        self.assertIs(first, p1)
        self.assertEqual(q.drain_leading_prompts(), [p2, p3])
        self.assertIs(await q.get(), cmp)
        self.assertFalse(q.has_kind("compact"))


class QuestionStoreTest(unittest.TestCase):
    def test_register_toggle_pop_and_prune(self) -> None:
        store = QuestionStore(max_items=2)
        q1 = PendingQuestion(
            token="t1",
            thread_id=10,
            message_id=101,
            preamble="",
            questions=[
                {"question": "Q1", "options": ["A", "B"], "is_multi_select": True}
            ],
        )
        q2 = PendingQuestion(
            token="t2",
            thread_id=20,
            message_id=102,
            preamble="",
            questions=[
                {"question": "Q2", "options": ["X", "Y"], "is_multi_select": False}
            ],
        )
        q3 = PendingQuestion(
            token="t3",
            thread_id=30,
            message_id=103,
            preamble="",
            questions=[
                {"question": "Q3", "options": ["M", "N"], "is_multi_select": False}
            ],
        )

        store.register(q1)
        store.toggle_option(q1, 0, 1)
        store.toggle_option(q1, 0, 0)
        store.toggle_option(q1, 0, 1)
        self.assertEqual(format_question_answer(q1), "A")

        store.register(q2)
        store.register(q3)
        self.assertIsNone(store.get("t1"))
        self.assertFalse(store.has_for_topic(10))
        self.assertTrue(store.has_for_topic(30))

        popped = store.pop_for_topic(20)
        self.assertIs(popped, q2)
        self.assertFalse(store.has_for_topic(20))


class DeliverFinalMessageTest(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        root = Path(self.tmp.name)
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
        )
        self.bridge = AgyBridge(cfg)

    def tearDown(self) -> None:
        self.bridge.store.close()
        self.tmp.cleanup()

    async def test_sends_fresh_message_and_deletes_status(self) -> None:
        self.bridge.store.note_message_id(42, 100)
        with (
            mock.patch(
                "agy_bridge.core.app.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=101)),
            ) as send_mock,
            mock.patch(
                "agy_bridge.core.app.edit_message_safe",
                new=mock.AsyncMock(),
            ) as edit_mock,
            mock.patch.object(
                type(self.bridge.app.bot),
                "delete_message",
                new=mock.AsyncMock(return_value=True),
            ) as del_mock,
        ):
            msg_id = await self.bridge._deliver_final_message(
                42, 100, "<b>Final</b>", preview="Final"
            )
            self.assertEqual(msg_id, 101)
            self.assertEqual(send_mock.await_count, 1)
            edit_mock.assert_not_awaited()
            del_mock.assert_awaited_once_with(chat_id=-100999, message_id=100)
            ref = self.bridge.store.get_message_ref(101)
            self.assertIsNotNone(ref)
            assert ref is not None
            self.assertEqual(ref["preview"], "Final")

    async def test_leaves_status_untouched_when_delete_fails(self) -> None:
        self.bridge.store.note_message_id(42, 200)
        with (
            mock.patch(
                "agy_bridge.core.app.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=201)),
            ) as send_mock,
            mock.patch(
                "agy_bridge.core.app.edit_message_safe",
                new=mock.AsyncMock(),
            ) as edit_mock,
            mock.patch.object(
                type(self.bridge.app.bot),
                "delete_message",
                new=mock.AsyncMock(side_effect=BadRequest("message can't be deleted")),
            ) as del_mock,
        ):
            msg_id = await self.bridge._deliver_final_message(
                42, 200, "<b>Reply</b>", preview="Reply"
            )
            self.assertEqual(msg_id, 201)
            self.assertEqual(send_mock.await_count, 1)
            del_mock.assert_awaited_once_with(chat_id=-100999, message_id=200)
            edit_mock.assert_not_awaited()

    async def test_retry_after_on_final_send_does_not_delete_status(self) -> None:
        self.bridge.store.note_message_id(42, 300)
        with (
            mock.patch(
                "agy_bridge.core.app.send_message_safe",
                new=mock.AsyncMock(side_effect=RetryAfter(2)),
            ),
            mock.patch.object(
                type(self.bridge.app.bot),
                "delete_message",
                new=mock.AsyncMock(),
            ) as del_mock,
        ):
            with self.assertRaises(RetryAfter):
                await self.bridge._deliver_final_message(
                    42, 300, "<b>Final</b>", preview="Final"
                )
            del_mock.assert_not_awaited()

    async def test_status_updater_renders_markdown_and_code_as_html(self) -> None:
        state = TopicState(thread_id=42)
        state.turn_busy = True
        updater = _TurnStatusUpdater(self.bridge, state)
        try:
            with (
                mock.patch(
                    "agy_bridge.telegram.status_card.send_message_safe",
                    new=mock.AsyncMock(return_value=SimpleNamespace(message_id=401)),
                ) as send_mock,
                mock.patch(
                    "agy_bridge.telegram.status_card.edit_message_safe",
                    new=mock.AsyncMock(return_value=True),
                ) as edit_mock,
            ):
                self.assertIsNone(updater.status_msg_id)
                send_mock.assert_not_awaited()

                await updater.on_progress("🚀 Starting agy service...")
                await asyncio.sleep(0.01)
                self.assertEqual(updater.status_msg_id, 401)
                self.assertEqual(send_mock.await_count, 1)
                self.assertEqual(send_mock.call_args.kwargs["parse_mode"], "HTML")
                self.assertEqual(
                    send_mock.call_args.args[3],
                    "⏳ 🚀 Starting agy service...",
                )
                edit_mock.assert_not_awaited()

                await updater.on_progress("🚀 Starting agy service...")
                await asyncio.sleep(0.06)
                self.assertEqual(send_mock.await_count, 1)
                edit_mock.assert_not_awaited()

                updater._last_edit_at = 0.0
                await updater.on_progress(
                    "✓ ✏️ Editing `AGENTS.template.md`\n→ **Analyzing** `app.py`"
                )
                await asyncio.sleep(0.08)
                self.assertEqual(edit_mock.await_count, 1)
                self.assertEqual(edit_mock.call_args.kwargs["parse_mode"], "HTML")
                rendered = edit_mock.call_args.args[3]
                self.assertIn("<code>AGENTS.template.md</code>", rendered)
                self.assertIn("<b>Analyzing</b> <code>app.py</code>", rendered)
        finally:
            await updater.stop()

    async def test_status_updater_is_non_blocking_and_coalesces_bursts(self) -> None:
        state = TopicState(thread_id=42)
        state.turn_busy = True
        updater = _TurnStatusUpdater(self.bridge, state)
        send_seq = [400]
        edited_texts: list[str] = []

        async def fake_send(*args, **kwargs):
            send_seq[0] += 1
            return SimpleNamespace(message_id=send_seq[0])

        async def slow_edit(*args, **kwargs):
            await asyncio.sleep(0.06)
            edited_texts.append(args[3])
            return True

        try:
            with (
                mock.patch("agy_bridge.telegram.status_card.send_message_safe", side_effect=fake_send),
                mock.patch("agy_bridge.telegram.status_card.edit_message_safe", side_effect=slow_edit),
                mock.patch.object(
                    type(self.bridge.app.bot),
                    "delete_message",
                    new=mock.AsyncMock(return_value=True),
                ),
            ):
                await updater.on_progress("Initial")
                await asyncio.sleep(0.01)
                self.assertEqual(updater.status_msg_id, 401)

                # Two rapid updates during slow HTTP edit coalesce into one latest edit.
                t0 = time.monotonic()
                await updater.on_progress("✓ 🌐 Search 1\n→ 🧠 Analyzing results...")
                self.assertLess(time.monotonic() - t0, 0.05)
                await asyncio.sleep(0.01)
                t1 = time.monotonic()
                await updater.on_progress("✓ 🌐 Search 1\n→ 🌐 Search 2")
                self.assertLess(time.monotonic() - t1, 0.05)

                await asyncio.sleep(0.15)
                self.assertEqual(len(edited_texts), 1)
                self.assertIn("Search 2", edited_texts[0])
                self.assertNotIn("Analyzing results", edited_texts[0])

                # reset_below_mid_turn invalidates any pending stale update.
                edited_texts.clear()
                await updater.on_progress("stale text")
                await asyncio.sleep(0.01)
                await updater.reset_below_mid_turn("⏳ Working...")
                self.assertEqual(updater.status_msg_id, 402)
                await asyncio.sleep(0.08)
                self.assertEqual(edited_texts, [])
                self.assertEqual(updater._last_status_text, "⏳ Working...")
        finally:
            await updater.stop()

        # stop() during in-flight initial send waits for it so status_msg_id is not leaked.
        state2 = TopicState(thread_id=43)
        state2.turn_busy = True
        updater2 = _TurnStatusUpdater(self.bridge, state2)
        send_started = asyncio.Event()

        async def slow_initial_send(*args, **kwargs):
            send_started.set()
            await asyncio.sleep(0.05)
            return SimpleNamespace(message_id=777)

        with (
            mock.patch("agy_bridge.telegram.status_card.send_message_safe", side_effect=slow_initial_send),
            mock.patch("agy_bridge.telegram.status_card.edit_message_safe", new=mock.AsyncMock(return_value=True)),
        ):
            await updater2.on_progress("Starting...")
            await send_started.wait()
            await updater2.stop()
            self.assertEqual(updater2.status_msg_id, 777)

        # Writing response bypasses long throttle sleep, edits immediately (< 50ms),
        # and re-arms Telegram's typing indicator strictly after the edit.
        self.bridge.config.status_throttle = 1.0
        state3 = TopicState(thread_id=44)
        state3.turn_busy = True
        updater3 = _TurnStatusUpdater(self.bridge, state3)
        urgent_edits: list[str] = []
        call_order: list[str] = []

        async def fast_edit(*args, **kwargs):
            call_order.append("edit")
            urgent_edits.append(args[3])
            return True

        async def record_typing(*args, **kwargs):
            call_order.append("typing")
            return True

        try:
            with (
                mock.patch("agy_bridge.telegram.status_card.send_message_safe", side_effect=fake_send),
                mock.patch("agy_bridge.telegram.status_card.edit_message_safe", side_effect=fast_edit),
                mock.patch.object(
                    type(self.bridge.app.bot),
                    "send_chat_action",
                    side_effect=record_typing,
                ) as typing_mock,
            ):
                await updater3.on_progress("🧠 Thinking...")
                await asyncio.sleep(0.02)
                self.assertEqual(updater3.status_msg_id, 403)
                typing_mock.assert_not_awaited()
                # Arm normal throttled edit so _writer_loop enters 1.0s sleep.
                await updater3.on_progress("🔍 Reading `bridge.py`")
                await asyncio.sleep(0.02)
                self.assertEqual(urgent_edits, [])
                typing_mock.assert_not_awaited()
                # Writing response wakes the throttled sleep and edits immediately.
                t_start = time.monotonic()
                await updater3.on_progress("✓ 🔍 Reading `bridge.py`\n→ ✍️ Writing response...")
                await asyncio.sleep(0.04)
                self.assertEqual(len(urgent_edits), 1)
                self.assertLess(time.monotonic() - t_start, 0.2)
                self.assertIn("Writing response...", urgent_edits[0])
                self.assertEqual(call_order, ["edit", "typing"])
                typing_mock.assert_awaited_once_with(
                    chat_id=-100999,
                    action="typing",
                    message_thread_id=44,
                )
        finally:
            await updater3.stop()
            self.bridge.config.status_throttle = 0.05

    async def test_idle_restart_delays_for_active_and_regular_queue_ignores_quota_hold_and_notifies_all_topics(self) -> None:
        from agy_bridge.core.topic_state import _PendingBatch

        self.bridge._ensure_topic_provisioned(GENERAL_THREAD_ID, label="General")
        self.bridge._ensure_topic_provisioned(42, label="Alpha")
        self.bridge._ensure_topic_provisioned(77, label="Beta")
        self.bridge._ensure_topic_provisioned(99, label="Held")

        # Quota-held topic with queued messages must NOT block idle restart.
        self.bridge.store.upsert_quota_hold(
            99,
            kind="prompt",
            prompt="paused prompt",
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
        self.bridge.store.set_topic_queue(99, [{"kind": "prompt", "text": "held follow-up"}])

        # Active turn + regular queued item + pending batch DO block idle restart.
        state42 = TopicState(thread_id=42)
        state42.turn_busy = True
        await state42.queue.put(QueueItem(kind="prompt", thread_id=42, text="regular queued"))
        self.bridge.topics[42] = state42
        self.bridge._batches[("text", 77)] = _PendingBatch(thread_id=77)

        fake_proc = mock.MagicMock()
        fake_proc.returncode = 0
        fake_proc.communicate = mock.AsyncMock(return_value=(b"", b""))
        call_order: list[str] = []

        async def _record_send_html(*args: object, **kwargs: object) -> None:
            call_order.append("send_html")

        async def _record_subproc(*args: object, **kwargs: object) -> mock.MagicMock:
            call_order.append("systemctl")
            return fake_proc

        try:
            with (
                mock.patch.object(self.bridge, "_send_html", side_effect=_record_send_html),
                mock.patch.object(self.bridge, "_send_plain", new=mock.AsyncMock()) as send_plain,
                mock.patch.object(
                    self.bridge.runner,
                    "update_agy",
                    new=mock.AsyncMock(
                        return_value=AgyUpdateResult(
                            ok=True, updated=False, before_version="1.6.2", after_version="1.6.2"
                        )
                    ),
                ),
                mock.patch(
                    "agy_bridge.telegram.commands.asyncio.create_subprocess_exec",
                    side_effect=_record_subproc,
                ) as sub_mock,
            ):
                # Trigger from two topics: /restart idle on 42 and IPC restart on 77.
                await self.bridge._cmd_restart_idle(42)
                ipc_res = await self.bridge._manage_idle_restart(
                    mode="schedule", notify_thread_ids=[77], check_update=True
                )
                self.assertTrue(ipc_res["already_pending"])
                self.assertEqual(ipc_res["notify_thread_ids"], [42, 77])
                self.assertEqual(
                    ipc_res["blockers"],
                    {
                        "active_turns": 1,
                        "queued_items": 1,
                        "pending_batches": 1,
                        "in_flight_ops": 0,
                    },
                )
                summary = self.bridge._format_pending_restart_summary()
                assert summary is not None
                self.assertIn("pending when quiet", summary)
                self.assertIn("Alpha, Beta", summary)

                await asyncio.sleep(0.03)
                sub_mock.assert_not_awaited()

                # Cancel clears pending restart cleanly.
                await self.bridge._cmd_restart_cancel(42)
                self.assertFalse(self.bridge._idle_restart_pending)
                self.assertIsNone(self.bridge._format_pending_restart_summary())

                # Re-schedule; clear regular blockers, keeping quota-held topic 99 untouched.
                await self.bridge._manage_idle_restart(
                    mode="schedule", notify_thread_ids=[42, 77], check_update=True
                )
                self.bridge._batches.clear()
                await state42.queue.get()
                state42.turn_busy = False

                # Simulate worker_active (e.g. /new after queue pop) -> blocks restart!
                state42.worker_active = True
                self.bridge._maybe_schedule_idle_restart()
                await asyncio.sleep(0.02)
                sub_mock.assert_not_awaited()
                state42.worker_active = False

                # Simulate in-flight upload/download/IPC op -> blocks restart until exited!
                with self.bridge._track_in_flight():
                    self.assertEqual(self.bridge._idle_restart_blockers()["in_flight_ops"], 1)
                    self.bridge._maybe_schedule_idle_restart()
                    await asyncio.sleep(0.02)
                    sub_mock.assert_not_awaited()

                # Simulate new turn arriving during update_agy check -> defers restart!
                orig_update = self.bridge.runner.update_agy
                update_entered = asyncio.Event()
                allow_update_finish = asyncio.Event()

                async def _slow_update(**kwargs: object) -> AgyUpdateResult:
                    update_entered.set()
                    await allow_update_finish.wait()
                    return await orig_update(**kwargs)

                with mock.patch.object(self.bridge.runner, "update_agy", side_effect=_slow_update):
                    # First reset task created when _track_in_flight exited.
                    self.bridge._cancel_idle_restart_task()
                    self.bridge._maybe_schedule_idle_restart()
                    await asyncio.wait_for(update_entered.wait(), timeout=1.0)
                    state42.turn_busy = True
                    allow_update_finish.set()
                    await asyncio.sleep(0.03)
                    self.assertTrue(self.bridge._idle_restart_pending)
                    sub_mock.assert_not_awaited()

                    # Once that new turn completes, idle restart fires immediately (0s delay).
                    state42.turn_busy = False
                    self.bridge._maybe_schedule_idle_restart()
                    await asyncio.sleep(0.03)

                sub_mock.assert_awaited_once()
                self.assertTrue(self.bridge._stop_event.is_set())
                notice_raw = self.bridge.store.get_meta("pending_startup_notice")
                assert notice_raw is not None
                notice = json.loads(notice_raw)
                self.assertEqual(notice["thread_ids"], [42, 77])

                send_plain.reset_mock()
                await self.bridge._deliver_pending_startup_notice()
                self.assertEqual(
                    [c.args for c in send_plain.await_args_list],
                    [
                        (42, "✅ Bridge restarted and reconnected."),
                        (77, "✅ Bridge restarted and reconnected."),
                    ],
                )

                # Calling /restart idle when already idle sends its confirmation BEFORE systemctl.
                self.bridge._stop_event.clear()
                call_order.clear()
                sub_mock.reset_mock()
                await self.bridge._cmd_restart_idle(42)
                await asyncio.sleep(0.03)
                self.assertEqual(call_order, ["send_html", "systemctl"])

                # --no-notify stores empty thread_ids and sends no startup message.
                self.bridge._stop_event.clear()
                send_plain.reset_mock()
                res_silent = await self.bridge._manage_idle_restart(
                    mode="schedule", notify_thread_ids=[], check_update=False
                )
                self.assertEqual(res_silent["notify_thread_ids"], [])
                await asyncio.sleep(0.03)
                self.assertTrue(self.bridge._stop_event.is_set())
                silent_notice = json.loads(
                    self.bridge.store.get_meta("pending_startup_notice") or "{}"
                )
                self.assertEqual(silent_notice["thread_ids"], [])
                await self.bridge._deliver_pending_startup_notice()
                send_plain.assert_not_awaited()
        finally:
            self.bridge._batches.clear()
            self.bridge.topics.pop(42, None)

    async def test_ipc_list_active_turns_and_topics_active_filter(self) -> None:
        self.bridge._ensure_topic_provisioned(GENERAL_THREAD_ID, label="General")
        self.bridge._ensure_topic_provisioned(42, label="Synth")
        self.bridge.store.upsert_active_turn(
            42,
            kind="prompt",
            prompt="Run long synth discovery smoke test",
            steered=False,
            dispatched=False,
            status_msg_id=None,
            outbox_snap=None,
            resume_count=0,
        )
        self.bridge.store.mark_active_turn_dispatched(42)
        self.bridge.store.set_active_turn_status_msg_id(42, 777)

        state = TopicState(thread_id=42)
        state.turn_busy = True
        await state.queue.put(QueueItem(kind="prompt", thread_id=42, text="follow-up"))
        self.bridge.topics[42] = state

        async def _ipc_call(payload: dict[str, object]) -> dict[str, object]:
            reader, writer = await asyncio.open_unix_connection(
                str(self.bridge.config.sock_path)
            )
            writer.write((json.dumps(payload) + "\n").encode("utf-8"))
            await writer.drain()
            raw = await reader.readline()
            writer.close()
            await writer.wait_closed()
            return json.loads(raw.decode("utf-8"))

        await self.bridge.ipc.start()
        try:
            res_all = await _ipc_call({"action": "list_active_turns"})
            self.assertTrue(res_all["ok"])
            self.assertEqual(res_all["count"], 1)
            item = res_all["active_turns"][0]
            self.assertEqual(item["thread_id"], 42)
            self.assertEqual(item["label"], "Synth")
            self.assertEqual(item["kind"], "prompt")
            self.assertTrue(item["dispatched"])
            self.assertTrue(item["busy"])
            self.assertEqual(item["status_msg_id"], 777)
            self.assertEqual(item["queued_count"], 1)
            self.assertGreaterEqual(item["elapsed_seconds"], 0.0)
            self.assertTrue(bool(item["started_at_iso"]))
            self.assertIn("synth discovery", item["prompt_preview"])

            res_synth = await _ipc_call({"action": "list_active_turns", "topic": "Synth"})
            self.assertEqual(res_synth["count"], 1)
            res_gen = await _ipc_call({"action": "list_active_turns", "topic": "general"})
            self.assertEqual(res_gen["count"], 0)
            self.assertEqual(res_gen["active_turns"], [])

            topics_all = await _ipc_call({"action": "list_topics"})
            self.assertEqual(topics_all["active_count"], 1)
            by_tid = {t["thread_id"]: t for t in topics_all["topics"]}
            self.assertTrue(by_tid[42]["active"])
            self.assertFalse(by_tid[GENERAL_THREAD_ID]["active"])

            topics_active = await _ipc_call(
                {"action": "list_topics", "active_only": True}
            )
            self.assertEqual(topics_active["count"], 1)
            self.assertEqual(topics_active["active_count"], 1)
            self.assertEqual([t["thread_id"] for t in topics_active["topics"]], [42])
        finally:
            await self.bridge.ipc.stop()
            self.bridge.topics.pop(42, None)

    async def test_mid_turn_tool_flush_skips_placeholder_and_silences_replacement(self) -> None:
        trace_path = Path(self.tmp.name) / "mid_turn_reset_trace.jsonl"
        cfg2 = BridgeConfig(
            bot_token="12345:TEST",
            allowed_user_id=111,
            allowed_chat_id=-100999,
            workspaces_dir=Path(self.tmp.name) / "ws_mt",
            db_path=Path(self.tmp.name) / "bridge_mt.db",
            sock_path=Path(self.tmp.name) / "bridge_mt.sock",
            agy_bin="/bin/true",
            agy_extra_args=[],
            api_base="http://127.0.0.1:1",
            poll_timeout=1,
            media_group_delay=0.15,
            status_throttle=1.0,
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
        bridge2 = AgyBridge(cfg2)
        clear_retry_cooldown(-100999)
        sent_calls: list[tuple[str, bool]] = []
        next_id = iter(range(900, 920))

        async def _fake_send(*args: object, **kwargs: object) -> SimpleNamespace:
            sent_calls.append((str(args[3]), bool(kwargs.get("disable_notification", False))))
            return SimpleNamespace(message_id=next(next_id))

        delete_mock = mock.AsyncMock(return_value=True)
        try:
            state = TopicState(thread_id=55)
            state.turn_busy = True
            updater = _TurnStatusUpdater(bridge2, state)
            try:
                with (
                    mock.patch("agy_bridge.telegram.status_card.send_message_safe", side_effect=_fake_send),
                    mock.patch.object(type(bridge2.app.bot), "delete_message", new=delete_mock),
                ):
                    await updater.on_progress("🧠 Thinking...")
                    await asyncio.sleep(0.02)
                    self.assertEqual(updater.status_msg_id, 900)
                    self.assertEqual(sent_calls[-1][1], False)

                    # reset_below_mid_turn(None) deletes the old card without posting a placeholder.
                    await updater.reset_below_mid_turn(None)
                    self.assertIsNone(updater.status_msg_id)
                    delete_mock.assert_awaited_once_with(chat_id=-100999, message_id=900)
                    self.assertEqual(len(sent_calls), 1)

                    # Next tool status sends immediately with disable_notification=True.
                    t0 = time.monotonic()
                    await updater.on_progress("⚙️ Benchmark...")
                    await asyncio.sleep(0.02)
                    self.assertLess(time.monotonic() - t0, 0.2)
                    self.assertEqual(updater.status_msg_id, 901)
                    self.assertEqual(len(sent_calls), 2)
                    self.assertIn("Benchmark...", sent_calls[1][0])
                    self.assertTrue(sent_calls[1][1])
            finally:
                await updater.stop()

            records = [
                json.loads(line)
                for line in trace_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            sent_reasons = [r.get("reason") for r in records if r.get("event") == "status_sent"]
            self.assertEqual(sent_reasons, ["initial", "post_mid_turn"])

            # _execute_agy_turn skips placeholder for tool flushes and keeps it for idle flushes.
            tid = 56
            bridge2._ensure_topic_provisioned(tid)
            bridge2.store.set_topic_model(tid, bridge2.config.preset_spec(bridge2.config.default_preset))
            state2 = TopicState(thread_id=tid)
            reset_mock = mock.AsyncMock()

            async def _fake_run_turn(*, on_mid_turn_text: object = None, **kwargs: object) -> AgyTurnResult:
                if callable(on_mid_turn_text):
                    await on_mid_turn_text("Starting benchmark.", "tool")
                    await on_mid_turn_text("Still waiting...", "idle")
                return AgyTurnResult(
                    conversation_id="conv-mt",
                    final_text="Done.",
                    status="SUCCESS",
                    duration_seconds=0.1,
                    total_tokens=10,
                    error=None,
                    cancelled=False,
                    exit_code=0,
                    delivered_mid_turn_count=2,
                )

            with (
                mock.patch.object(bridge2.runner, "run_turn", new=_fake_run_turn),
                mock.patch("agy_bridge.core.app.send_message_safe", side_effect=_fake_send),
                mock.patch("agy_bridge.core.app._TurnStatusUpdater.reset_below_mid_turn", new=reset_mock),
                mock.patch("agy_bridge.core.app._TurnStatusUpdater.on_progress", new=mock.AsyncMock()),
            ):
                await bridge2._execute_agy_turn(
                    state2,
                    "run bench",
                    thinking_status="🧠 Thinking...",
                    empty_success_msg="Done",
                    dispatch_outbox=False,
                )
            self.assertEqual(
                reset_mock.await_args_list,
                [mock.call(None), mock.call("⏳ Working...")],
            )
        finally:
            bridge2.store.close()
            bridge2.trace.close()

    async def test_writing_response_triggers_typing_indicator_all_paths(self) -> None:
        trace_path = Path(self.tmp.name) / "typing_trace.jsonl"
        cfg2 = BridgeConfig(
            bot_token="12345:TEST",
            allowed_user_id=111,
            allowed_chat_id=-100999,
            workspaces_dir=Path(self.tmp.name) / "ws2",
            db_path=Path(self.tmp.name) / "bridge2.db",
            sock_path=Path(self.tmp.name) / "bridge2.sock",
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
        bridge2 = AgyBridge(cfg2)
        clear_retry_cooldown(-100999)
        try:
            # 1) Initial send_message_safe on #General (thread_id=1 -> includes message_thread_id=1 for sendChatAction)
            state_gen = TopicState(thread_id=1)
            state_gen.turn_busy = True
            updater_gen = _TurnStatusUpdater(bridge2, state_gen)
            order_gen: list[str] = []

            async def send_gen(*args, **kwargs):
                order_gen.append("send_initial")
                return SimpleNamespace(message_id=901)

            async def typing_gen(*args, **kwargs):
                order_gen.append("typing")
                return True

            try:
                with (
                    mock.patch("agy_bridge.telegram.status_card.send_message_safe", side_effect=send_gen),
                    mock.patch.object(
                        type(bridge2.app.bot),
                        "send_chat_action",
                        side_effect=typing_gen,
                    ) as typing_mock,
                ):
                    await updater_gen.on_progress("✍️ Writing response...")
                    await asyncio.sleep(0.03)
                    self.assertEqual(order_gen, ["send_initial", "typing"])
                    self.assertIsNotNone(updater_gen._typing_task)
                    typing_mock.assert_awaited_once_with(
                        chat_id=-100999,
                        action="typing",
                        message_thread_id=1,
                    )
            finally:
                await updater_gen.stop()

            records = [
                json.loads(line)
                for line in trace_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            typing_evs = [r for r in records if r.get("event") == "typing_sent"]
            self.assertEqual(len(typing_evs), 1)
            self.assertEqual(typing_evs[0].get("reason"), "writing_response")
            self.assertEqual(typing_evs[0].get("tid"), 1)
            self.assertEqual(typing_evs[0].get("sent_thread_id"), 1)

            # 2) Reanchored send on a custom topic (thread_id=77)
            state_re = TopicState(thread_id=77)
            state_re.turn_busy = True
            updater_re = _TurnStatusUpdater(bridge2, state_re)
            order_re: list[str] = []
            re_seq = [1000]

            async def send_re(*args, **kwargs):
                re_seq[0] += 1
                order_re.append(f"send_{re_seq[0]}")
                return SimpleNamespace(message_id=re_seq[0])

            async def delete_re(*args, **kwargs):
                order_re.append("retire_delete")
                return True

            async def typing_re(*args, **kwargs):
                order_re.append("typing")
                return True

            try:
                with (
                    mock.patch("agy_bridge.telegram.status_card.send_message_safe", side_effect=send_re),
                    mock.patch.object(
                        type(bridge2.app.bot),
                        "delete_message",
                        side_effect=delete_re,
                    ),
                    mock.patch.object(
                        type(bridge2.app.bot),
                        "send_chat_action",
                        side_effect=typing_re,
                    ) as typing_mock,
                ):
                    await updater_re.on_progress("🧠 Thinking...")
                    await asyncio.sleep(0.02)
                    self.assertEqual(updater_re.status_msg_id, 1001)
                    typing_mock.assert_not_awaited()
                    # Simulate a newer message in topic 77 forcing reanchor
                    bridge2.store.note_message_id(77, 1050)
                    order_re.clear()
                    await updater_re.on_progress("✍️ Writing response...")
                    await asyncio.sleep(0.04)
                    self.assertEqual(order_re, ["send_1002", "retire_delete", "typing"])
                    typing_mock.assert_awaited_once_with(
                        chat_id=-100999,
                        action="typing",
                        message_thread_id=77,
                    )
            finally:
                await updater_re.stop()

            # 3) RetryAfter during send_chat_action is caught and records chat cooldown
            state_ra = TopicState(thread_id=88)
            state_ra.turn_busy = True
            updater_ra = _TurnStatusUpdater(bridge2, state_ra)
            try:
                with (
                    mock.patch(
                        "agy_bridge.telegram.status_card.send_message_safe",
                        new=mock.AsyncMock(return_value=SimpleNamespace(message_id=1101)),
                    ),
                    mock.patch.object(
                        type(bridge2.app.bot),
                        "send_chat_action",
                        new=mock.AsyncMock(side_effect=RetryAfter(2)),
                    ),
                ):
                    await updater_ra.on_progress("✍️ Writing response...")
                    await asyncio.sleep(0.03)
                    self.assertGreater(remaining_retry_wait(-100999), 0.0)
            finally:
                await updater_ra.stop()
                clear_retry_cooldown(-100999)

            # 4) BadRequest when passing message_thread_id=1 (e.g. non-forum supergroup) falls back to no thread_id
            state_fb = TopicState(thread_id=1)
            state_fb.turn_busy = True
            updater_fb = _TurnStatusUpdater(bridge2, state_fb)
            fb_calls: list[dict[str, object]] = []

            async def typing_fb(*args, **kwargs):
                fb_calls.append(dict(kwargs))
                if len(fb_calls) == 1:
                    raise BadRequest("Chat is not a forum")
                return True

            try:
                with (
                    mock.patch(
                        "agy_bridge.telegram.status_card.send_message_safe",
                        new=mock.AsyncMock(return_value=SimpleNamespace(message_id=1201)),
                    ),
                    mock.patch.object(
                        type(bridge2.app.bot),
                        "send_chat_action",
                        side_effect=typing_fb,
                    ),
                ):
                    await updater_fb.on_progress("✍️ Writing response...")
                    await asyncio.sleep(0.03)
                    self.assertIsNotNone(updater_fb._typing_task)
                    self.assertEqual(
                        fb_calls,
                        [
                            {"chat_id": -100999, "action": "typing", "message_thread_id": 1},
                            {"chat_id": -100999, "action": "typing"},
                        ],
                    )
            finally:
                await updater_fb.stop()

            records_fb = [
                json.loads(line)
                for line in trace_path.read_text(encoding="utf-8").splitlines()
                if line.strip()
            ]
            typing_fb_evs = [r for r in records_fb if r.get("event") == "typing_sent"]
            self.assertEqual(len(typing_fb_evs), 3)
            self.assertIsNone(typing_fb_evs[-1].get("sent_thread_id"))
        finally:
            clear_retry_cooldown(-100999)
            bridge2.store.close()
            bridge2.trace.close()

    def test_status_updater_renders_without_unnecessary_truncation_and_preserves_footer(self) -> None:
        medium = "💭 " + ("detailed_thought_word " * 25).strip() + "\n→ 🔍 Reading `bridge.py`"
        rendered_medium = _TurnStatusUpdater._render_html(medium)
        self.assertNotIn("…", rendered_medium)
        self.assertIn("detailed_thought_word", rendered_medium)
        self.assertIn("<code>bridge.py</code>", rendered_medium)

        huge_words = " ".join(f"word_{i:04d}" for i in range(600))
        huge = f"💭 {huge_words}\n→ 🔍 Reading `bridge.py`"
        self.assertGreater(len(huge), 4000)
        rendered_huge = _TurnStatusUpdater._render_html(huge)
        ET.fromstring(f"<root>{rendered_huge}</root>")
        self.assertLessEqual(len(rendered_huge), 4096)
        self.assertIn("…", rendered_huge)
        self.assertTrue(rendered_huge.endswith("\n→ 🔍 Reading <code>bridge.py</code>"))

    async def test_enqueue_control_compact_feedback_and_dedup(self) -> None:
        state = self.bridge._get_topic_state(42)
        state.turn_busy = True
        state.active_kind = "prompt"
        with mock.patch(
            "agy_bridge.core.app.send_message_safe",
            new=mock.AsyncMock(return_value=SimpleNamespace(message_id=501)),
        ) as send_mock:
            await self.bridge._enqueue_control(42, "compact", "", None)
            self.assertEqual(state.queue.qsize(), 1)
            self.assertIn("Queued /compact", send_mock.call_args.args[3])
            self.assertTrue(send_mock.call_args.kwargs.get("disable_notification"))

            await self.bridge._enqueue_control(42, "compact", "", None)
            self.assertEqual(state.queue.qsize(), 1)
            self.assertIn("already queued", send_mock.call_args.args[3])

            state.queue.clear()
            state.active_kind = "compact"
            await self.bridge._enqueue_control(42, "compact", "", None)
            self.assertEqual(state.queue.qsize(), 0)
            self.assertIn("already in progress", send_mock.call_args.args[3])

    async def test_enqueue_prompt_steers_before_queued_compact_and_protects_active_compact(
        self,
    ) -> None:
        state = self.bridge._get_topic_state(42)
        state.turn_busy = True

        # Active prompt with queued /compact -> steered prompt inserts ahead of /compact.
        state.active_kind = "prompt"
        run_prompt = mock.MagicMock()
        state.active_run = run_prompt
        await state.queue.put(QueueItem(kind="compact", thread_id=42))
        await self.bridge._enqueue_prompt(42, "steer me")
        run_prompt.cancel.assert_called_once()
        self.assertTrue(state.steered)
        first = await state.queue.get()
        second = await state.queue.get()
        self.assertEqual((first.kind, first.text, first.steered), ("prompt", "steer me", True))
        self.assertEqual(second.kind, "compact")

        # Active /compact -> normal prompt does not cancel compaction and queues behind it.
        state.steered = False
        state.active_kind = "compact"
        run_compact = mock.MagicMock()
        state.active_run = run_compact
        with mock.patch(
            "agy_bridge.core.app.send_message_safe",
            new=mock.AsyncMock(return_value=SimpleNamespace(message_id=502)),
        ) as send_mock:
            await self.bridge._enqueue_prompt(42, "wait for compact")
        run_compact.cancel.assert_not_called()
        self.assertFalse(state.steered)
        self.assertIn("Compaction in progress", send_mock.call_args.args[3])
        queued = await state.queue.get()
        self.assertEqual((queued.kind, queued.text, queued.steered), ("prompt", "wait for compact", False))

        # Active prompt with queued /new -> normal prompt waits behind /new without cancelling.
        state.active_kind = "prompt"
        run_new_wait = mock.MagicMock()
        state.active_run = run_new_wait
        await state.queue.put(QueueItem(kind="new", thread_id=42))
        await self.bridge._enqueue_prompt(42, "after new")
        run_new_wait.cancel.assert_not_called()
        self.assertEqual((await state.queue.get()).kind, "new")
        after_new = await state.queue.get()
        self.assertEqual((after_new.kind, after_new.text, after_new.steered), ("prompt", "after new", False))

    async def test_auto_resume_exhaustion_stops_after_max_attempts(self) -> None:
        self.bridge.store.upsert_topic(42, self.bridge.workspaces.ensure_workspace(42))
        self.bridge.store.upsert_active_turn(
            42,
            kind="prompt",
            prompt="crash loop task",
            dispatched=True,
            status_msg_id=812,
            resume_count=MAX_AUTO_RESUME_ATTEMPTS,
        )
        self.bridge.store.set_topic_queue(
            42, [{"kind": "compact", "text": "", "steered": False}]
        )
        with (
            mock.patch(
                "agy_bridge.core.app.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=813)),
            ) as send_mock,
            mock.patch.object(
                type(self.bridge.app.bot),
                "delete_message",
                new=mock.AsyncMock(return_value=True),
            ) as del_mock,
        ):
            await self.bridge._resume_interrupted_work()
        del_mock.assert_awaited_once_with(chat_id=-100999, message_id=812)
        self.assertEqual(send_mock.await_count, 1)
        self.assertIn("stopped automatic retries", send_mock.call_args.args[3])
        self.assertEqual(self.bridge.store.list_active_turns(), [])
        self.assertEqual(self.bridge.store.list_topic_queues(), {})
        state = self.bridge.topics.get(42)
        if state is not None:
            if state.worker_task is not None and not state.worker_task.done():
                state.worker_task.cancel()
                await asyncio.gather(state.worker_task, return_exceptions=True)
            self.assertTrue(state.queue.empty())

    def test_parse_quota_exceeded_true_and_false_positives(self) -> None:
        hit1 = parse_quota_exceeded(
            "⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 1h29m34s."
        )
        self.assertIsNotNone(hit1)
        assert hit1 is not None
        self.assertEqual(hit1[1], 5374.0)

        hit2 = parse_quota_exceeded("⚠️ Rate limit exceeded. Resets in 11m59s.")
        self.assertIsNotNone(hit2)
        assert hit2 is not None
        self.assertEqual(hit2[1], 719.0)

        hit3 = parse_quota_exceeded("⚠ Quota limit reached. Resets in 45s.")
        self.assertIsNotNone(hit3)
        assert hit3 is not None
        self.assertEqual(hit3[1], 45.0)

        hit_no_time = parse_quota_exceeded("⚠ Individual quota reached.")
        self.assertIsNotNone(hit_no_time)
        assert hit_no_time is not None
        self.assertIsNone(hit_no_time[1])

        hit_err = parse_quota_exceeded(
            "", "RESOURCE_EXHAUSTED: quota exceeded, resets in 2m"
        )
        self.assertIsNotNone(hit_err)
        assert hit_err is not None
        self.assertEqual(hit_err[1], 120.0)

        self.assertIsNone(
            parse_quota_exceeded(
                "Here is why:\n\n⚠ Individual quota reached came from agy."
            )
        )
        self.assertIsNone(
            parse_quota_exceeded(
                "The agent reported '⚠ Individual quota reached' in an earlier turn."
            )
        )

    async def test_check_quota_exceeded_uses_usage_authoritatively_and_falls_back(
        self,
    ) -> None:
        ws = self.bridge.workspaces.ensure_workspace(42)
        spec = self.bridge.config.preset_spec(self.bridge.config.default_preset)

        # Normal text never invokes get_usage()
        with mock.patch.object(
            self.bridge.runner, "get_usage", new=mock.AsyncMock()
        ) as usage_mock:
            res_norm = await self.bridge._check_quota_exceeded(
                ws, spec, "Normal answer mentioning quota.", None
            )
        self.assertIsNone(res_norm)
        usage_mock.assert_not_awaited()

        # Candidate warning + healthy /usage -> not depleted
        healthy_usage = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "five_hour_pct": 84.0,
                    "five_hour_reset": "2099-01-01T00:00:00Z",
                    "weekly_pct": 41.0,
                }
            ]
        }
        with mock.patch.object(
            self.bridge.runner, "get_usage", new=mock.AsyncMock(return_value=healthy_usage)
        ) as usage_mock2:
            res_healthy = await self.bridge._check_quota_exceeded(
                ws, spec, "⚠ Simulated warning only", None
            )
        self.assertIsNone(res_healthy)
        usage_mock2.assert_awaited_once()

        # Candidate warning + depleted /usage -> uses /usage reset timestamp
        depleted_usage = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "five_hour_pct": 0.0,
                    "five_hour_reset": "2099-01-01T00:00:00Z",
                    "weekly_pct": 41.0,
                }
            ]
        }
        with mock.patch.object(
            self.bridge.runner, "get_usage", new=mock.AsyncMock(return_value=depleted_usage)
        ):
            res_hit = await self.bridge._check_quota_exceeded(
                ws, spec, "⚠ Individual quota reached. Resets soon.", None
            )
        self.assertIsNotNone(res_hit)
        assert res_hit is not None
        expected_ts = 4070908800.0 + self.bridge._quota_buffer_seconds
        self.assertAlmostEqual(res_hit[1], expected_ts, places=1)

        # If /usage raises, fall back to parse_quota_exceeded()
        t_before = time.time()
        with mock.patch.object(
            self.bridge.runner,
            "get_usage",
            new=mock.AsyncMock(side_effect=RuntimeError("usage failed")),
        ):
            res_fb = await self.bridge._check_quota_exceeded(
                ws, spec, "⚠ Individual quota reached. Resets in 45s.", None
            )
        self.assertIsNotNone(res_fb)
        assert res_fb is not None
        self.assertGreaterEqual(res_fb[1], t_before + 44.0 + self.bridge._quota_buffer_seconds)

    async def test_cmd_usage_sends_placeholder_and_replaces_in_place(self) -> None:
        clear_retry_cooldown(self.bridge.config.allowed_chat_id)
        healthy_usage = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "five_hour_pct": 84.0,
                    "five_hour_reset": "2099-01-01T00:00:00Z",
                    "weekly_pct": 41.0,
                    "weekly_reset": "2099-01-07T00:00:00Z",
                }
            ]
        }

        # 1. Success: sends "⏳ Checking usage..." then edits the same message with HTML usage
        events: list[str] = []

        async def _fake_send(*args, **kwargs):
            events.append("send")
            return SimpleNamespace(message_id=501)

        async def _fake_edit(*args, **kwargs):
            events.append("edit")
            return SimpleNamespace(message_id=501)

        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(return_value=healthy_usage),
            ),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", side_effect=_fake_send) as send_mock,
            mock.patch("agy_bridge.telegram.commands.edit_message_safe", side_effect=_fake_edit) as edit_mock,
        ):
            await self.bridge._cmd_usage(42)

        self.assertEqual(events, ["send", "edit"])
        send_mock.assert_awaited_once()
        self.assertEqual(send_mock.call_args.args[3], "⏳ Checking usage...")
        self.assertEqual(send_mock.call_args.kwargs.get("parse_mode"), None)
        self.assertIs(send_mock.call_args.kwargs.get("retry_on_flood"), False)
        edit_mock.assert_awaited_once()
        self.assertEqual(edit_mock.call_args.args[2], 501)
        self.assertIn("Gemini Models", edit_mock.call_args.args[3])
        self.assertEqual(edit_mock.call_args.kwargs.get("parse_mode"), "HTML")
        ref = self.bridge.store.get_message_ref(501)
        self.assertIsNotNone(ref)
        assert ref is not None
        self.assertEqual(ref["sender"], "bot (bridge)")
        self.assertIn("Gemini Models", ref["preview"])

        # 2. Error: replaces placeholder with plain error message and records it
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(side_effect=RuntimeError("boom")),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=502)),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.edit_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=502)),
            ) as err_edit_mock,
        ):
            await self.bridge._cmd_usage(42)

        err_edit_mock.assert_awaited_once()
        self.assertEqual(err_edit_mock.call_args.args[2], 502)
        self.assertEqual(
            err_edit_mock.call_args.args[3], "⚠️ Failed to query agy /usage: boom"
        )
        self.assertIsNone(err_edit_mock.call_args.kwargs.get("parse_mode"))
        err_ref = self.bridge.store.get_message_ref(502)
        self.assertIsNotNone(err_ref)
        assert err_ref is not None
        self.assertIn("boom", err_ref["preview"])

        # 3. Edit failure fallback: falls back to _send_html / _send_plain
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(return_value=healthy_usage),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=503)),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.edit_message_safe",
                new=mock.AsyncMock(side_effect=RuntimeError("deleted")),
            ),
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as fb_html,
            mock.patch.object(self.bridge, "_send_plain", new=mock.AsyncMock()) as fb_plain,
        ):
            await self.bridge._cmd_usage(42)
        fb_html.assert_awaited_once()
        self.assertIn("Gemini Models", fb_html.call_args.args[1])
        fb_plain.assert_not_awaited()

        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(side_effect=RuntimeError("boom2")),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=504)),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.edit_message_safe",
                new=mock.AsyncMock(side_effect=RuntimeError("deleted")),
            ),
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as fb_html2,
            mock.patch.object(self.bridge, "_send_plain", new=mock.AsyncMock()) as fb_plain2,
        ):
            await self.bridge._cmd_usage(42)
        fb_plain2.assert_awaited_once_with(42, "⚠️ Failed to query agy /usage: boom2")
        fb_html2.assert_not_awaited()

        # 4. Placeholder send failure fallback: get_usage still completes and delivers via _send_html
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(return_value=healthy_usage),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(side_effect=RuntimeError("net err")),
            ),
            mock.patch("agy_bridge.telegram.commands.edit_message_safe", new=mock.AsyncMock()) as ph_fail_edit,
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as ph_fail_html,
        ):
            await self.bridge._cmd_usage(42)
        ph_fail_edit.assert_not_awaited()
        ph_fail_html.assert_awaited_once()
        self.assertIn("Gemini Models", ph_fail_html.call_args.args[1])

        # 5. Bare asyncio.TimeoutError (empty str(exc)) still displays exception type
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(side_effect=asyncio.TimeoutError()),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=505)),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.edit_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=505)),
            ) as bare_err_edit_mock,
        ):
            await self.bridge._cmd_usage(42)
        self.assertEqual(
            bare_err_edit_mock.call_args.args[3],
            "⚠️ Failed to query agy /usage: TimeoutError",
        )

        # 6. Descriptive TimeoutError preserves the full timeout reason
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(
                    side_effect=TimeoutError("agy /usage timed out after 30s")
                ),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=506)),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.edit_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=506)),
            ) as desc_err_edit_mock,
        ):
            await self.bridge._cmd_usage(42)
        self.assertEqual(
            desc_err_edit_mock.call_args.args[3],
            "⚠️ Failed to query agy /usage: agy /usage timed out after 30s",
        )

    async def test_cmd_usage_raw_and_invalid_arg(self) -> None:
        clear_retry_cooldown(self.bridge.config.allowed_chat_id)

        # 1. Valid JSON raw response: uses get_usage_raw, edits placeholder with pretty-printed JSON block
        raw_payload = json.dumps(
            {
                "status": "SUCCESS",
                "command": {"name": "usage", "data": {"groups": [{"name": "Gemini <Models>", "disabled": True}]}},
            }
        )
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage_raw",
                new=mock.AsyncMock(return_value=raw_payload),
            ) as raw_mock,
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(),
            ) as parsed_mock,
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=601)),
            ) as send_mock,
            mock.patch(
                "agy_bridge.telegram.commands.edit_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=601)),
            ) as edit_mock,
        ):
            await self.bridge._cmd_usage(42, "raw")

        raw_mock.assert_awaited_once()
        parsed_mock.assert_not_awaited()
        self.assertEqual(send_mock.call_args.args[3], "⏳ Checking usage...")
        edited_html = edit_mock.call_args.args[3]
        self.assertEqual(edit_mock.call_args.args[2], 601)
        self.assertEqual(edit_mock.call_args.kwargs.get("parse_mode"), "HTML")
        self.assertTrue(edited_html.startswith('<pre><code class="language-json">'))
        self.assertTrue(edited_html.endswith("</code></pre>"))
        self.assertIn("Gemini &lt;Models&gt;", edited_html)
        self.assertIn("&quot;disabled&quot;: true", edited_html)
        ref = self.bridge.store.get_message_ref(601)
        self.assertIsNotNone(ref)
        assert ref is not None
        self.assertEqual(ref["sender"], "bot (bridge)")

        # 2. Non-JSON raw response: escapes HTML inside <pre>
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage_raw",
                new=mock.AsyncMock(return_value="plain <raw> output"),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=602)),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.edit_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=602)),
            ) as plain_edit_mock,
        ):
            await self.bridge._cmd_usage(42, " RAW ")

        self.assertEqual(
            plain_edit_mock.call_args.args[3],
            "<pre>plain &lt;raw&gt; output</pre>",
        )

        # 3. Long raw response (>3800 chars): edits placeholder with chunk 0 and sends overflow chunks
        huge_raw = "x" * 4500
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage_raw",
                new=mock.AsyncMock(return_value=huge_raw),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.send_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=603)),
            ),
            mock.patch(
                "agy_bridge.telegram.commands.edit_message_safe",
                new=mock.AsyncMock(return_value=SimpleNamespace(message_id=603)),
            ) as long_edit_mock,
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as extra_html_mock,
        ):
            await self.bridge._cmd_usage(42, "raw")

        self.assertTrue(long_edit_mock.call_args.args[3].startswith("<pre>"))
        extra_html_mock.assert_awaited_once()
        self.assertIn("x", extra_html_mock.call_args.args[1])

        # 4. Invalid argument: sends short usage help without invoking runner
        with (
            mock.patch.object(self.bridge.runner, "get_usage_raw", new=mock.AsyncMock()) as raw_unused,
            mock.patch.object(self.bridge.runner, "get_usage", new=mock.AsyncMock()) as parsed_unused,
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as help_html_mock,
        ):
            await self.bridge._cmd_usage(42, "bogus")

        raw_unused.assert_not_awaited()
        parsed_unused.assert_not_awaited()
        help_html_mock.assert_awaited_once_with(
            42, "Usage: <code>/usage</code> or <code>/usage raw</code>"
        )

    def test_forward_origin_formatting_and_reply_context(self) -> None:
        from datetime import datetime, timezone

        self.bridge.bot_username = "GummyAgyBot"
        dt = datetime(2026, 12, 2, 12, 30, 0, tzinfo=timezone.utc)
        expected_ts = dt.astimezone().strftime("%Y-%m-%d %H:%M")

        # 1. None when forward_origin is absent
        self.assertIsNone(self.bridge._format_forward_context(SimpleNamespace(text="plain")))

        # 2. User origin: self-bot, other bot, and regular user
        msg_self_bot = SimpleNamespace(
            forward_origin=SimpleNamespace(
                type="user",
                date=dt,
                sender_user=SimpleNamespace(
                    full_name="Test Bot", username="GummyAgyBot", is_bot=True
                ),
            )
        )
        self.assertEqual(
            self.bridge._format_forward_context(msg_self_bot),
            f"[Forwarded from Test Bot (@GummyAgyBot, this bot), originally sent {expected_ts}]",
        )

        msg_other_bot = SimpleNamespace(
            forward_origin=SimpleNamespace(
                type="user",
                date=dt,
                sender_user=SimpleNamespace(
                    first_name="Helper", last_name="Bot", username="helper_bot", is_bot=True
                ),
            )
        )
        self.assertEqual(
            self.bridge._format_forward_context(msg_other_bot),
            f"[Forwarded from Helper Bot (@helper_bot, bot), originally sent {expected_ts}]",
        )

        msg_user = SimpleNamespace(
            forward_origin=SimpleNamespace(
                type="user",
                date=dt,
                sender_user=SimpleNamespace(
                    full_name="Alice Smith", username="alice", is_bot=False
                ),
            )
        )
        self.assertEqual(
            self.bridge._format_forward_context(msg_user),
            f"[Forwarded from Alice Smith (@alice), originally sent {expected_ts}]",
        )

        # 3. Hidden user, chat, and channel origins
        msg_hidden = SimpleNamespace(
            forward_origin=SimpleNamespace(
                type="hidden_user",
                date=dt,
                sender_user_name="Hidden Bob",
            )
        )
        self.assertEqual(
            self.bridge._format_forward_context(msg_hidden),
            f"[Forwarded from Hidden Bob, originally sent {expected_ts}]",
        )

        msg_chat = SimpleNamespace(
            forward_origin=SimpleNamespace(
                type="chat",
                date=dt,
                sender_chat=SimpleNamespace(title="Dev Group", username="devgrp"),
                author_signature="Mod",
            )
        )
        self.assertEqual(
            self.bridge._format_forward_context(msg_chat),
            f"[Forwarded from Dev Group (@devgrp), by Mod, originally sent {expected_ts}]",
        )

        msg_channel = SimpleNamespace(
            forward_origin=SimpleNamespace(
                type="channel",
                date=dt,
                chat=SimpleNamespace(title="News Wire", username="newswire"),
                message_id=42,
                author_signature="Editor",
            )
        )
        self.assertEqual(
            self.bridge._format_forward_context(msg_channel),
            f"[Forwarded from channel News Wire (@newswire) #42, by Editor, originally sent {expected_ts}]",
        )

        # 4. _render_prompt_from_parts with forwarded text + follow-up burst and media without caption
        prompt_burst = _render_prompt_from_parts(
            [
                {
                    "msg_id": 10,
                    "forward_context": "[Forwarded from Alice (@alice), originally sent 2026-12-02 14:30]",
                    "text": "Original post body",
                },
                {"msg_id": 11, "text": "What do you think?"},
            ]
        )
        self.assertEqual(
            prompt_burst,
            "[Forwarded from Alice (@alice), originally sent 2026-12-02 14:30]\n"
            "Original post body\n\nWhat do you think?",
        )

        prompt_media = _render_prompt_from_parts(
            [
                {
                    "msg_id": 12,
                    "forward_context": "[Forwarded from Hidden Bob]",
                    "files": ["inbox/report.pdf"],
                }
            ]
        )
        self.assertEqual(
            prompt_media,
            "[Forwarded from Hidden Bob]\n\n"
            "[User uploaded file(s) saved in workspace:\n- inbox/report.pdf]\n\n"
            "Please inspect the uploaded file(s) and respond.",
        )

        # 5. Replying to a forwarded message includes "— forwarded from ..." (quoted & unquoted)
        fwd_reply_msg = SimpleNamespace(
            message_id=777,
            text="Forwarded body line one and two",
            from_user=SimpleNamespace(is_bot=False),
            forward_origin=msg_self_bot.forward_origin,
        )
        unquoted_ctx = self.bridge._format_reply_context(
            SimpleNamespace(reply_to_message=fwd_reply_msg, quote=None)
        )
        assert unquoted_ctx is not None
        self.assertIn(
            f"[User is replying to their earlier message (#777) — forwarded from Test Bot (@GummyAgyBot, this bot), originally sent {expected_ts}:",
            unquoted_ctx,
        )
        self.assertIn("Forwarded body line one and two]", unquoted_ctx)

        quoted_ctx = self.bridge._format_reply_context(
            SimpleNamespace(
                reply_to_message=fwd_reply_msg,
                quote=SimpleNamespace(text="line one"),
            )
        )
        assert quoted_ctx is not None
        self.assertIn(
            f"[User is replying to their earlier message (#777) — forwarded from Test Bot (@GummyAgyBot, this bot), originally sent {expected_ts} — quoted excerpt:",
            quoted_ctx,
        )
        self.assertIn('"line one"', quoted_ctx)

    def test_topic_rename_not_overwritten_by_reply_root(self) -> None:
        # 1. Label source authority detection
        created_msg = SimpleNamespace(forum_topic_created=SimpleNamespace(name="Initial Name"))
        edited_msg = SimpleNamespace(forum_topic_edited=SimpleNamespace(name="Renamed Topic"))
        fallback_msg = SimpleNamespace(
            text="hi",
            reply_to_message=SimpleNamespace(
                forum_topic_created=SimpleNamespace(name="Initial Name")
            ),
        )
        self.assertEqual(
            self.bridge._extract_topic_label_info(created_msg), ("Initial Name", True)
        )
        self.assertEqual(
            self.bridge._extract_topic_label_info(edited_msg), ("Renamed Topic", True)
        )
        self.assertEqual(
            self.bridge._extract_topic_label_info(fallback_msg), ("Initial Name", False)
        )

        # 2. Renamed label in store is never overwritten by subsequent fallback messages
        ws77 = self.bridge._ensure_topic_provisioned(77, label="Initial Name", overwrite_label=True)
        self.assertEqual(self.bridge.store.get_topic(77)["label"], "Initial Name")
        self.bridge._apply_topic_label(77, "Renamed Topic", authoritative=True)
        self.assertEqual(self.bridge.store.get_topic(77)["label"], "Renamed Topic")

        # Simulate a later normal message carrying old root forum_topic_created.name
        self.bridge._apply_topic_label(77, "Initial Name", authoritative=False)
        self.bridge._ensure_topic_provisioned(77, label="Initial Name")
        self.bridge.store.upsert_topic(77, ws77, label="Initial Name", overwrite_label=False)
        self.assertEqual(self.bridge.store.get_topic(77)["label"], "Renamed Topic")

        # 3. Generic default label ("Topic 78") IS replaced when fallback arrives
        self.bridge._ensure_topic_provisioned(78)
        self.assertEqual(self.bridge.store.get_topic(78)["label"], "Topic 78")
        self.bridge._apply_topic_label(78, "Fallback Name", authoritative=False)
        self.assertEqual(self.bridge.store.get_topic(78)["label"], "Fallback Name")

    def test_external_reply_story_and_subtarget_replies(self) -> None:
        from datetime import datetime, timezone

        dt = datetime(2026, 12, 2, 14, 0, 0, tzinfo=timezone.utc)
        ext_msg = SimpleNamespace(
            reply_to_message=None,
            quote=SimpleNamespace(
                text="highlighted clause",
                entities=[
                    SimpleNamespace(
                        type="text_link", offset=12, length=6, url="https://clause.dev"
                    )
                ],
            ),
            external_reply=SimpleNamespace(
                origin=SimpleNamespace(
                    type="channel",
                    date=dt,
                    chat=SimpleNamespace(title="Legal Updates", username="legalup"),
                    message_id=901,
                    author_signature=None,
                ),
                chat=SimpleNamespace(title="Legal Updates", username="legalup"),
                message_id=901,
                photo=[SimpleNamespace(file_id="p1", width=800, height=600, file_size=5000)],
                link_preview_options=SimpleNamespace(url="https://legal.example/full"),
            ),
        )
        ext_ctx = self.bridge._format_reply_context(ext_msg)
        assert ext_ctx is not None
        self.assertIn("User is replying to an external message from channel Legal Updates (@legalup) #901", ext_ctx)
        self.assertIn('"highlighted [clause](https://clause.dev)"', ext_ctx)
        self.assertIn("[photo, 800x600]", ext_ctx)
        self.assertIn("[Link preview URL: https://legal.example/full]", ext_ctx)

        story_reply_msg = SimpleNamespace(
            reply_to_message=None,
            quote=SimpleNamespace(text="cool slide", entities=()),
            reply_to_story=SimpleNamespace(
                chat=SimpleNamespace(title="Friend Channel", username="friendch"),
                id=55,
            ),
        )
        story_ctx = self.bridge._format_reply_context(story_reply_msg)
        assert story_ctx is not None
        self.assertIn("User is replying to a Telegram story (from Friend Channel (@friendch), story #55)", story_ctx)
        self.assertIn('"cool slide"', story_ctx)

        sub_reply_msg = SimpleNamespace(
            reply_to_checklist_task_id=3,
            reply_to_poll_option_id="opt_b",
            reply_to_message=SimpleNamespace(
                message_id=404,
                from_user=SimpleNamespace(is_bot=False),
                text="",
                checklist=SimpleNamespace(
                    title="Sprint",
                    tasks=[SimpleNamespace(id=3, text="Ship dark mode", completion_date=None)],
                ),
                poll=SimpleNamespace(
                    question="Pick color?",
                    options=[
                        SimpleNamespace(text="Red", persistent_id="opt_a", voter_count=0),
                        SimpleNamespace(text="Blue", persistent_id="opt_b", voter_count=2),
                    ],
                ),
            ),
            quote=None,
        )
        sub_ctx = self.bridge._format_reply_context(sub_reply_msg)
        assert sub_ctx is not None
        self.assertIn('targeting checklist task #3 ("Ship dark mode")', sub_ctx)
        self.assertIn('poll option "Blue"', sub_ctx)

    def test_non_file_content_and_rich_media_metadata(self) -> None:
        from datetime import timedelta

        # 1. Venue wins over co-present location
        venue_msg = SimpleNamespace(
            venue=SimpleNamespace(
                title="Blue Bottle",
                address="66 Mint St",
                location=SimpleNamespace(latitude=37.7825, longitude=-122.4077),
                google_place_id="gp_123",
            ),
            location=SimpleNamespace(latitude=37.7825, longitude=-122.4077),
        )
        vdesc = self.bridge._describe_non_file_content(venue_msg)
        assert vdesc is not None
        self.assertTrue(vdesc.startswith("[Venue: Blue Bottle — 66 Mint St"))
        self.assertIn("google_place_id: gp_123", vdesc)
        self.assertNotIn("[Location:", vdesc)

        # 2. Live location with timedelta live_period
        live_loc_msg = SimpleNamespace(
            location=SimpleNamespace(
                latitude=32.0853,
                longitude=34.7818,
                live_period=timedelta(minutes=15),
                horizontal_accuracy=12.5,
                heading=90,
            )
        )
        ldesc = self.bridge._describe_non_file_content(live_loc_msg)
        self.assertEqual(
            ldesc,
            "[Live location: 32.085300, 34.781800 (for 15m, accuracy ~12.5m, heading 90°)]",
        )

        # 3. Contact, Quiz Poll, Checklist + Done/Added, Dice, Invoice, PaidMedia, Pinned
        rich_msg = SimpleNamespace(
            contact=SimpleNamespace(
                first_name="Dana",
                last_name="Levi",
                phone_number="+972501234567",
                user_id=9876,
                vcard="BEGIN:VCARD\nEMAIL:dana@example.com\nEND:VCARD",
            ),
            poll=SimpleNamespace(
                type="quiz",
                question="Capital of Israel?",
                is_closed=False,
                is_anonymous=False,
                allows_multiple_answers=False,
                correct_option_id=0,
                options=[
                    SimpleNamespace(text="Jerusalem", voter_count=3),
                    SimpleNamespace(text="Haifa", voter_count=1),
                ],
                explanation="Basic geography",
            ),
            checklist=SimpleNamespace(
                title="Launch",
                tasks=[
                    SimpleNamespace(id=1, text="Build", completion_date=1700000000),
                    SimpleNamespace(id=2, text="Deploy", completion_date=None),
                ],
            ),
            checklist_tasks_done=SimpleNamespace(
                checklist_message=SimpleNamespace(
                    message_id=50,
                    checklist=SimpleNamespace(tasks=[SimpleNamespace(id=1, text="Build")]),
                ),
                marked_as_done_task_ids=[1],
                marked_as_not_done_task_ids=[],
            ),
            dice=SimpleNamespace(emoji="🎯", value=6),
            invoice=SimpleNamespace(
                title="Pro Plan",
                description="Monthly",
                currency="USD",
                total_amount=1999,
            ),
            paid_media=SimpleNamespace(star_count=50, paid_media=[SimpleNamespace(), SimpleNamespace()]),
            pinned_message=SimpleNamespace(message_id=333, text="Important rules"),
        )
        rdesc = self.bridge._describe_non_file_content(rich_msg)
        assert rdesc is not None
        self.assertIn("[Contact: Dana Levi, +972501234567, user_id=9876", rdesc)
        self.assertIn("EMAIL:dana@example.com", rdesc)
        self.assertIn("[Quiz (non-anonymous): Capital of Israel?", rdesc)
        self.assertIn("1. Jerusalem ✓ (3 votes)", rdesc)
        self.assertIn("Explanation: Basic geography", rdesc)
        self.assertIn("[Checklist: Launch", rdesc)
        self.assertIn("- [x] (#1) Build", rdesc)
        self.assertIn("- [ ] (#2) Deploy", rdesc)
        self.assertIn('[Checklist update on checklist #50: marked done: #1 ("Build")]', rdesc)
        self.assertIn("[Dice: 🎯 rolled 6]", rdesc)
        self.assertIn("[Invoice: Pro Plan — Monthly (1999 USD, smallest units)]", rdesc)
        self.assertIn("[Paid media: 2 item(s), 50 Stars]", rdesc)
        self.assertIn("[User pinned message #333: Important rules]", rdesc)

        # 4. Media metadata formatting with timedelta & int + spoiler + bare mock preservation
        self.assertIsNone(
            self.bridge._format_media_meta(SimpleNamespace(), "document", SimpleNamespace(file_name="plain.txt"))
        )
        self.assertEqual(
            self.bridge._format_media_meta(
                SimpleNamespace(has_media_spoiler=True),
                "photo",
                SimpleNamespace(width=1280, height=720),
            ),
            "photo, 1280x720, spoiler",
        )
        self.assertEqual(
            self.bridge._format_media_meta(
                SimpleNamespace(),
                "audio",
                SimpleNamespace(
                    performer="Daft Punk",
                    title="Voyager",
                    duration=timedelta(minutes=3, seconds=47),
                    mime_type="audio/mpeg",
                ),
            ),
            "audio: Daft Punk - Voyager, 3m 47s, audio/mpeg",
        )
        self.assertEqual(
            self.bridge._format_media_meta(
                SimpleNamespace(),
                "sticker",
                SimpleNamespace(is_animated=True, is_video=False, emoji="🎉", set_name="PartyPack"),
                thumb_only=True,
            ),
            "animated sticker thumbnail, emoji: 🎉, set: PartyPack",
        )
        self.assertEqual(
            self.bridge._format_media_meta(
                SimpleNamespace(),
                "video_note",
                SimpleNamespace(duration=19, length=384),
            ),
            "video note, 19s, 384x384",
        )

        # 5. Extra message context: via_bot, sender_chat/sig, link_preview_options, inline buttons on forward
        extra_msg = SimpleNamespace(
            via_bot=SimpleNamespace(first_name="GIF Bot", username="gif", is_bot=True),
            sender_chat=SimpleNamespace(title="Announcements", username="ann"),
            author_signature="Editor",
            forward_origin=None,
            link_preview_options=SimpleNamespace(url="https://preview.example/item"),
        )
        extra_out = self.bridge._format_extra_message_context(extra_msg, rendered_text="look at this")
        assert extra_out is not None
        self.assertIn("[Sent via inline bot GIF Bot (@gif, bot)]", extra_out)
        self.assertIn("[Sent on behalf of Announcements (@ann), signed by Editor]", extra_out)
        self.assertIn("[Link preview URL: https://preview.example/item]", extra_out)

        # Link preview URL is not duplicated if already present in rendered_text
        extra_dedup = self.bridge._format_extra_message_context(
            SimpleNamespace(link_preview_options=SimpleNamespace(url="https://preview.example/item")),
            rendered_text="check https://preview.example/item",
        )
        self.assertIsNone(extra_dedup)

        # Forwarded inline buttons preserved
        fwd_btn_msg = SimpleNamespace(
            forward_origin=SimpleNamespace(type="hidden_user", sender_user_name="Bot"),
            reply_markup=SimpleNamespace(
                inline_keyboard=[[SimpleNamespace(text="Open Doc", url="https://docs.dev")]]
            ),
        )
        self.assertIn(
            "[Inline buttons: [Open Doc](https://docs.dev)]",
            self.bridge._format_extra_message_context(fwd_btn_msg, "") or "",
        )

    async def test_notify_if_host_rebooted_lifecycle(self) -> None:
        # 1. First run: seeds last_boot_id without alerting
        with (
            mock.patch("agy_bridge.core.app.read_boot_id", return_value="boot-1111-aaaa"),
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as send_mock,
        ):
            self.assertFalse(await self.bridge._notify_if_host_rebooted())
        send_mock.assert_not_awaited()
        self.assertEqual(self.bridge.store.get_meta("last_boot_id"), "boot-1111-aaaa")

        # 2. Same boot_id (service restart only): no alert
        with (
            mock.patch("agy_bridge.core.app.read_boot_id", return_value="boot-1111-aaaa"),
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as send_mock,
        ):
            self.assertFalse(await self.bridge._notify_if_host_rebooted())
        send_mock.assert_not_awaited()

        # 3. Boot ID changed: sends alert to General with decoded watchdog bootstatus
        with (
            mock.patch("agy_bridge.core.app.read_boot_id", return_value="boot-2222-bbbb"),
            mock.patch("agy_bridge.core.app.read_watchdog_bootstatus", return_value=0x20),
            mock.patch("agy_bridge.core.app.read_uptime_str", return_value="1m"),
            mock.patch("agy_bridge.core.app.socket.gethostname", return_value="gummy"),
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as send_mock,
        ):
            self.assertTrue(await self.bridge._notify_if_host_rebooted())
        send_mock.assert_awaited_once()
        tid_arg, msg_arg = send_mock.await_args.args
        self.assertEqual(tid_arg, GENERAL_THREAD_ID)
        self.assertIn("watchdog reset", msg_arg)
        self.assertIn("boot-222", msg_arg)
        self.assertEqual(self.bridge.store.get_meta("last_boot_id"), "boot-2222-bbbb")

        # 4. Boot ID changed with handled_reboot=True (/reboot): updates meta without duplicating
        with (
            mock.patch("agy_bridge.core.app.read_boot_id", return_value="boot-3333-cccc"),
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()) as send_mock,
        ):
            self.assertFalse(await self.bridge._notify_if_host_rebooted(handled_reboot=True))
        send_mock.assert_not_awaited()
        self.assertEqual(self.bridge.store.get_meta("last_boot_id"), "boot-3333-cccc")

        # 5. TelegramError preserves previous last_boot_id for retry
        with (
            mock.patch("agy_bridge.core.app.read_boot_id", return_value="boot-4444-dddd"),
            mock.patch("agy_bridge.core.app.read_watchdog_bootstatus", return_value=0),
            mock.patch.object(
                self.bridge, "_send_html", new=mock.AsyncMock(side_effect=TelegramError("down"))
            ),
        ):
            self.assertFalse(await self.bridge._notify_if_host_rebooted())
        self.assertEqual(self.bridge.store.get_meta("last_boot_id"), "boot-3333-cccc")

    async def test_execute_agy_turn_handles_acp_error_cleanly(self) -> None:
        state = self.bridge._get_topic_state(42)
        sent_texts: list[str] = []

        async def fake_send(*args: object, **kwargs: object) -> SimpleNamespace:
            if len(args) >= 4:
                sent_texts.append(str(args[3]))
            return SimpleNamespace(message_id=700 + len(sent_texts))

        with (
            mock.patch.object(
                self.bridge.runner,
                "run_turn",
                new=mock.AsyncMock(side_effect=AcpError("Unknown model ID: gemini-4-neon-high")),
            ),
            mock.patch("agy_bridge.core.app.send_message_safe", new=mock.AsyncMock(side_effect=fake_send)),
            mock.patch("agy_bridge.telegram.status_card.send_message_safe", new=mock.AsyncMock(side_effect=fake_send)),
            mock.patch.object(
                type(self.bridge.app.bot),
                "delete_message",
                new=mock.AsyncMock(return_value=True),
            ),
        ):
            await self.bridge._execute_agy_turn(
                state,
                "hi",
                thinking_status="🧠 Thinking...",
                empty_success_msg="✅ Done.",
                dispatch_outbox=False,
            )

        self.assertFalse(state.turn_busy)
        self.assertEqual(self.bridge.store.list_active_turns(), [])
        joined = "\n".join(sent_texts)
        self.assertIn("agy failed (ERROR)", joined)
        self.assertIn("Unknown model ID: gemini-4-neon-high", joined)
        self.assertIn("/model", joined)
        self.assertIn("/restart", joined)
        self.assertNotIn("Internal bridge error", joined)

    async def test_cmd_restart_updates_agy_and_startup_notice_reports_versions(self) -> None:
        fake_proc = mock.MagicMock()
        fake_proc.returncode = 0
        fake_proc.communicate = mock.AsyncMock(return_value=(b"", b""))

        with (
            mock.patch.object(
                self.bridge.runner,
                "update_agy",
                new=mock.AsyncMock(
                    return_value=AgyUpdateResult(
                        ok=True,
                        updated=True,
                        before_version="1.5.30",
                        after_version="1.5.31",
                    )
                ),
            ) as upd_mock,
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()),
            mock.patch.object(self.bridge, "_send_plain", new=mock.AsyncMock()) as send_plain,
            mock.patch("agy_bridge.telegram.commands.asyncio.create_subprocess_exec", new=mock.AsyncMock(return_value=fake_proc)),
        ):
            await self.bridge._cmd_restart(42)

            upd_mock.assert_awaited_once_with(timeout=45.0, reason="cmd_restart", recycle_acp=False)
            notice_raw = self.bridge.store.get_meta("pending_startup_notice")
            assert notice_raw is not None
            notice = json.loads(notice_raw)
            self.assertTrue(notice["agy_updated"])
            self.assertEqual(notice["agy_before"], "1.5.30")
            self.assertEqual(notice["agy_after"], "1.5.31")
            self.assertIsNone(notice["agy_update_error"])

            await self.bridge._deliver_pending_startup_notice()
            self.assertEqual(
                send_plain.await_args_list[-1].args,
                (42, "✅ Bridge restarted and reconnected (updated agy 1.5.30 → 1.5.31)."),
            )

        # Even if update_agy raises, /restart still executes systemctl and reports notice cleanly.
        self.bridge._stop_event.clear()
        with (
            mock.patch.object(
                self.bridge.runner,
                "update_agy",
                new=mock.AsyncMock(side_effect=RuntimeError("boom")),
            ),
            mock.patch.object(self.bridge, "_send_html", new=mock.AsyncMock()),
            mock.patch.object(self.bridge, "_send_plain", new=mock.AsyncMock()) as send_plain2,
            mock.patch("agy_bridge.telegram.commands.asyncio.create_subprocess_exec", new=mock.AsyncMock(return_value=fake_proc)) as sub_mock,
        ):
            await self.bridge._cmd_restart(42)
            sub_mock.assert_awaited_once()
            await self.bridge._deliver_pending_startup_notice()
            self.assertIn("agy update check failed: boom", send_plain2.await_args_list[-1].args[1])

        # Unchanged version keeps clean default notice.
        self.bridge.store.set_meta(
            "pending_startup_notice",
            json.dumps({"thread_id": 42, "kind": "restart", "agy_updated": False}),
        )
        with mock.patch.object(self.bridge, "_send_plain", new=mock.AsyncMock()) as send_plain3:
            await self.bridge._deliver_pending_startup_notice()
        self.assertEqual(
            send_plain3.await_args_list[-1].args,
            (42, "✅ Bridge restarted and reconnected."),
        )

    async def test_periodic_agy_update_check_loop_runs_and_stops_cleanly(self) -> None:
        self.bridge.config.agy_update_check_interval = 0.02
        called = asyncio.Event()
        pricing_called = asyncio.Event()

        async def _fake_update(**kwargs: object) -> AgyUpdateResult:
            called.set()
            return AgyUpdateResult(
                ok=True,
                updated=False,
                before_version="1.5.31",
                after_version="1.5.31",
            )

        async def _fake_pricing() -> None:
            pricing_called.set()

        with (
            mock.patch.object(self.bridge.runner, "update_agy", side_effect=_fake_update) as upd_mock,
            mock.patch.object(self.bridge, "_refresh_model_pricing", side_effect=_fake_pricing) as pr_mock,
        ):
            task = asyncio.create_task(self.bridge._agy_update_check_loop())
            await asyncio.wait_for(called.wait(), timeout=2.0)
            await asyncio.wait_for(pricing_called.wait(), timeout=2.0)
            self.bridge._stop_event.set()
            await asyncio.wait_for(task, timeout=2.0)

        upd_mock.assert_called()
        pr_mock.assert_called()
        self.assertEqual(
            upd_mock.call_args.kwargs,
            {"timeout": 90.0, "reason": "periodic", "recycle_acp": True},
        )

    async def test_cmd_status_includes_bridge_agy_acp_update_and_quota_hold(self) -> None:
        from agy_bridge.telegram.formatters import AcpStatusInfo

        self.bridge.config.agy_update_check_interval = 14400.0
        self.bridge._bridge_rev = "1ae27f5"
        self.bridge._started_at = time.monotonic() - 3720.0
        self.bridge._next_update_check_at = time.monotonic() + 7200.0
        self.bridge._ensure_topic_provisioned(42, label="DevOps")
        self.bridge.store.upsert_quota_hold(
            42,
            kind="prompt",
            prompt="continue",
            steered=False,
            had_work=True,
            outbox_snap={},
            quota_group="Gemini Models",
            reset_at=time.time() + 1800.0,
            auto_resume=True,
            retry_count=0,
            notice_msg_id=None,
            reason_text="quota exhausted",
        )

        acp_info = AcpStatusInfo(
            enabled=True,
            running=True,
            version="1.5.31",
            uptime_seconds=1800.0,
            pid=9876,
            sessions=3,
        )
        sent_html: list[str] = []

        async def _capture_html(tid: int, body: str, **kwargs: object) -> None:
            sent_html.append(body)

        with (
            mock.patch.object(
                self.bridge.runner,
                "get_cached_agy_version",
                new=mock.AsyncMock(return_value="1.5.31"),
            ),
            mock.patch.object(
                self.bridge.runner,
                "get_acp_status",
                return_value=acp_info,
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
        ):
            await self.bridge._cmd_status(42)

        self.assertEqual(len(sent_html), 1)
        out = sent_html[0]
        self.assertIn("<b>🤖 Bridge &amp; agy</b>", out)
        self.assertIn("rev <code>1ae27f5</code>", out)
        self.assertIn("<b>agy CLI:</b> <code>1.5.31</code>", out)
        self.assertIn("🟢 <code>1.5.31</code> · up 30m · 3 sessions · PID <code>9876</code>", out)
        self.assertIn("<b>Updates:</b> every 4h (next in ", out)
        self.assertIn("<b>Quota hold:</b> ⏸️ paused (auto-resume in ", out)

        # Once last_update_result is populated, summary reflects outcome instead of next-in countdown.
        self.bridge.runner.last_update_at = time.monotonic() - 120.0
        self.bridge.runner.last_update_result = AgyUpdateResult(
            ok=True,
            updated=False,
            before_version="1.5.31",
            after_version="1.5.31",
        )
        sent_html.clear()
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_cached_agy_version",
                new=mock.AsyncMock(return_value="1.5.31"),
            ),
            mock.patch.object(
                self.bridge.runner,
                "get_acp_status",
                return_value=acp_info,
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
        ):
            await self.bridge._cmd_status(42)

        self.assertIn("<b>Updates:</b> every 4h (last 2m ago: up to date)", sent_html[0])

    async def test_cmd_cost_status_usage_and_run_turn_persistence(self) -> None:
        from agy_bridge.agy.runner import AgyTurnResult
        from agy_bridge.telegram.formatters import AcpStatusInfo

        self.bridge._ensure_topic_provisioned(42, label="News")
        self.bridge.store.set_conversation_id(42, "conv-42")
        now_ts = time.time()
        self.bridge.store.record_turn_cost(
            thread_id=42,
            conversation_id="conv-42",
            kind="prompt",
            model="gemini-pro-orchestrator-neon",
            status="SUCCESS",
            duration_s=30.0,
            total_tokens=200_000,
            token_usage={"input": 20_000, "cache_read": 175_000, "output": 5_000, "thinking": 2_000, "total": 200_000},
            cost_usd={
                "pricing_model": "gemini-4-neon+gemini-4-hydrogen",
                "input_usd": 0.045,
                "cache_read_usd": 0.02,
                "output_usd": 0.055,
                "thinking_usd": 0.02,
                "total_usd": 0.12,
                "estimated": False,
                "by_model": [
                    {"model": "gemini-4-neon", "steps": 1, "input": 10_000, "cache_read": 75_000, "output": 2_000, "total": 87_000, "input_usd": 0.03, "cache_read_usd": 0.01125, "output_usd": 0.03, "total_usd": 0.07125},
                    {"model": "gemini-4-hydrogen", "steps": 1, "input": 10_000, "cache_read": 100_000, "output": 3_000, "total": 113_000, "input_usd": 0.015, "cache_read_usd": 0.00875, "output_usd": 0.025, "total_usd": 0.04875},
                ],
            },
            finished_at=now_ts - 60,
        )
        # Older turn inside current cycle (3d window starts at now - 3d)
        self.bridge.store.record_turn_cost(
            thread_id=1,
            conversation_id="conv-1",
            kind="prompt",
            model="gemini-helium-low",
            status="SUCCESS",
            duration_s=5.0,
            total_tokens=10_000,
            token_usage={"input": 8_000, "cache_read": 0, "output": 2_000, "thinking": 0, "total": 10_000},
            cost_usd={"pricing_model": "gemini-helium", "input_usd": 0.012, "cache_read_usd": 0.0, "output_usd": 0.015, "thinking_usd": 0.0, "total_usd": 0.027, "estimated": False},
            finished_at=now_ts - 2 * 86400,
        )
        # Turn inside rolling 7d but BEFORE current cycle start (now - 5d < now - 3d)
        self.bridge.store.record_turn_cost(
            thread_id=1,
            conversation_id="conv-1",
            kind="prompt",
            model="gemini-helium-low",
            status="SUCCESS",
            duration_s=4.0,
            total_tokens=20_000,
            token_usage={"input": 16_000, "cache_read": 0, "output": 4_000, "thinking": 0, "total": 20_000},
            cost_usd={"pricing_model": "gemini-helium", "input_usd": 0.02, "cache_read_usd": 0.0, "output_usd": 0.03, "thinking_usd": 0.0, "total_usd": 0.05, "estimated": False},
            finished_at=now_ts - 5 * 86400,
        )

        reset_iso = datetime.fromtimestamp(now_ts + 4 * 86400, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        usage_with_reset = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "five_hour_pct": 80.0,
                    "weekly_pct": 70.0,
                    "weekly_reset": reset_iso,
                }
            ]
        }

        sent_html: list[str] = []

        async def _capture_html(tid: int, text: str, **kwargs: object) -> None:
            sent_html.append(text)

        usage_mock = mock.AsyncMock(return_value=usage_with_reset)
        with (
            mock.patch.object(self.bridge.runner, "get_usage", new=usage_mock),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", new=mock.AsyncMock(return_value=None)),
        ):
            await self.bridge._cmd_cost(42, "")
            await self.bridge._cmd_cost(42, "cycle")
            await self.bridge._cmd_cost(42, "quota")
            await self.bridge._cmd_cost(42, "24h")
            await self.bridge._cmd_cost(42, "7d")
            await self.bridge._cmd_cost(42, "30d")
            await self.bridge._cmd_cost(42, "topic")
            await self.bridge._cmd_cost(42, "all")
            await self.bridge._cmd_cost(42, "bogus")

        # First /cost queried /usage once; subsequent /cost cycle and /cost quota hit cache
        self.assertEqual(usage_mock.await_count, 1)
        cached = self.bridge.store.get_weekly_quota_reset()
        assert cached is not None
        self.assertEqual(cached["reset_iso"], reset_iso)

        self.assertIn("Current 7d Cycle", sent_html[0])
        self.assertIn("Gemini Models:", sent_html[0])
        self.assertIn("$0.147 (2 turns", sent_html[0])
        self.assertIn("• <b>Session:</b> $0.120", sent_html[0])
        self.assertRegex(
            sent_html[0],
            r"• <b>Last turn:</b> \$0\.120 \((?:[A-Z][a-z]{2} \d{2} )?\d{2}:\d{2}:\d{2}–(?:[A-Z][a-z]{2} \d{2} )?\d{2}:\d{2}:\d{2} · 30s · 200K tok",
        )
        self.assertIn("Current 7d Cycle", sent_html[1])
        self.assertIn("$0.147 (2 turns", sent_html[1])
        self.assertIn("Current 7d Cycle", sent_html[2])
        self.assertIn("Past 24h", sent_html[3])
        self.assertIn("$0.120 (1 turn", sent_html[3])
        self.assertIn("Past 7d", sent_html[4])
        self.assertIn("$0.197 (3 turns", sent_html[4])
        self.assertIn("Past 30d", sent_html[5])
        self.assertIn("Topic: News", sent_html[6])
        self.assertNotIn("<b>By topic</b>", sent_html[6])
        self.assertIn("All Time", sent_html[7])
        self.assertIn("Usage: <code>/cost [cycle|24h|7d|30d|topic|all]</code>", sent_html[8])

        # /status includes 1-line Spend summary
        sent_html.clear()
        with (
            mock.patch.object(self.bridge.runner, "get_cached_agy_version", new=mock.AsyncMock(return_value="1.6.1")),
            mock.patch.object(self.bridge.runner, "get_acp_status", return_value=AcpStatusInfo(enabled=True, running=False)),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
        ):
            await self.bridge._cmd_status(42)
        self.assertIn("• <b>Spend:</b> session $0.120 (1 turn) · last $0.120", sent_html[0])

        # /usage with weekly_reset shows 24h + cycle spend
        sent_html.clear()
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(return_value=usage_with_reset),
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", new=mock.AsyncMock(return_value=None)),
        ):
            await self.bridge._cmd_usage(42)
        self.assertIn("Bridge spend:</b> 24h $0.120 · cycle $0.147", sent_html[0])

        # /usage falls back to rolling 7d when neither live response nor cache has a reset
        self.bridge.store.delete_meta("weekly_quota_reset")
        sent_html.clear()
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(return_value={"groups": [{"name": "Gemini Models", "five_hour_pct": 80.0, "weekly_pct": 70.0}]}),
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", new=mock.AsyncMock(return_value=None)),
        ):
            await self.bridge._cmd_usage(42)
        self.assertIn("Bridge spend:</b> 24h $0.120 · 7d $0.197", sent_html[0])

        # _run_turn persists completed turn cost into SessionStore
        fake_res = AgyTurnResult(
            conversation_id="conv-42",
            final_text="ok",
            status="SUCCESS",
            duration_seconds=4.2,
            total_tokens=5000,
            error=None,
            cancelled=False,
            exit_code=0,
            model="gemini-helium-low",
            token_usage={"input": 4000, "cache_read": 0, "output": 1000, "thinking": 200, "total": 5000},
            cost_usd={
                "pricing_model": "gemini-helium",
                "input_usd": 0.006,
                "cache_read_usd": 0.0,
                "output_usd": 0.0075,
                "thinking_usd": 0.0015,
                "total_usd": 0.0135,
                "estimated": False,
                "by_model": [{"model": "gemini-helium", "steps": 1, "input": 4000, "cache_read": 0, "output": 1000, "total": 5000, "input_usd": 0.006, "cache_read_usd": 0.0, "output_usd": 0.0075, "total_usd": 0.0135}],
            },
        )
        self.bridge.store.set_topic_model(
            42, {"model": "gemini-helium-low", "label": "Gemini Helium Low"}
        )
        with (
            mock.patch.object(self.bridge.runner, "run_turn", new=mock.AsyncMock(return_value=fake_res)),
            mock.patch.object(self.bridge, "_deliver_final_message", new=mock.AsyncMock()),
            mock.patch("agy_bridge.core.app._TurnStatusUpdater.on_progress", new=mock.AsyncMock()),
            mock.patch("agy_bridge.core.app._TurnStatusUpdater.stop", new=mock.AsyncMock()),
        ):
            await self.bridge._execute_agy_turn(
                self.bridge._get_topic_state(42),
                "hi",
                "🧠 Thinking...",
                "(empty)",
                False,
            )
        latest = self.bridge.store.get_latest_turn_cost(thread_id=42)
        assert latest is not None
        self.assertAlmostEqual(latest["total_usd"], 0.0135, places=6)
        self.assertEqual(latest["total_tokens"], 5000)

    async def test_reply_cmd_cost_exact_links_timestamp_and_states(self) -> None:
        from datetime import datetime, timezone
        from agy_bridge.agy.runner import AgyTurnResult

        self.bridge._ensure_topic_provisioned(42, label="Synth")
        self.bridge.store.set_conversation_id(42, "conv-synth")
        self.bridge.store.set_topic_model(
            42, {"model": "gemini-helium-low", "label": "Gemini Helium Low"}
        )

        # Seed a user source message
        self.bridge.store.record_message(
            500, 42, "user", "make a sound", kind="text", full_text="make a sound"
        )
        outbox_file = self.bridge.workspaces.ensure_workspace(42) / "outbox" / "note.txt"
        outbox_file.parent.mkdir(parents=True, exist_ok=True)
        outbox_file.write_text("hello", encoding="utf-8")

        next_mid = iter(range(501, 520))

        async def _fake_send(*args: object, **kwargs: object) -> SimpleNamespace:
            return SimpleNamespace(message_id=next(next_mid), date=datetime.now(timezone.utc), text="chunk")

        async def _fake_send_artifact(bot: object, chat_id: int, tid: int, path: Path, on_sent: object = None, **kwargs: object) -> str:
            msg = SimpleNamespace(message_id=next(next_mid), date=datetime.now(timezone.utc))
            if callable(on_sent):
                on_sent(msg)
            return "document"

        async def _fake_run_turn(*, on_mid_turn_text: object = None, **kwargs: object) -> AgyTurnResult:
            if callable(on_mid_turn_text):
                await on_mid_turn_text("working update")
            return AgyTurnResult(
                conversation_id="conv-synth",
                final_text="A" * 4000 + "\n\n" + "B" * 200,
                status="SUCCESS",
                duration_seconds=3.5,
                total_tokens=10_000,
                error=None,
                cancelled=False,
                exit_code=0,
                model="gemini-helium-low",
                token_usage={"input": 8_000, "cache_read": 0, "output": 2_000, "thinking": 0, "total": 10_000},
                cost_usd={
                    "pricing_model": "gemini-helium",
                    "input_usd": 0.012,
                    "cache_read_usd": 0.0,
                    "output_usd": 0.015,
                    "thinking_usd": 0.0,
                    "total_usd": 0.027,
                    "estimated": False,
                    "by_model": [
                        {"model": "gemini-helium", "steps": 1, "input": 8_000, "cache_read": 0, "output": 2_000, "total": 10_000, "input_usd": 0.012, "cache_read_usd": 0.0, "output_usd": 0.015, "total_usd": 0.027}
                    ],
                },
            )

        with (
            mock.patch.object(self.bridge.runner, "run_turn", new=_fake_run_turn),
            mock.patch("agy_bridge.core.app.send_message_safe", new=_fake_send),
            mock.patch("agy_bridge.core.app.send_artifact_safe", new=_fake_send_artifact),
            mock.patch("agy_bridge.core.app._TurnStatusUpdater.on_progress", new=mock.AsyncMock()),
            mock.patch("agy_bridge.core.app._TurnStatusUpdater.stop", new=mock.AsyncMock()),
        ):
            await self.bridge._execute_agy_turn(
                self.bridge._get_topic_state(42),
                "make a sound",
                "🧠 Thinking...",
                "(empty)",
                True,
                source_msgs=[{"msg_id": 500}],
            )
            latest = self.bridge.store.get_latest_turn_cost(thread_id=42)
            assert latest is not None
            tc_id = latest["id"]
            # Verify outbox artifact linking too via direct helper
            await self.bridge._dispatch_outbox_artifacts(42, [outbox_file], turn_cost_id=tc_id)

        for mid in (500, 501, 502, 503, 504):
            ref = self.bridge.store.get_message_ref(mid)
            assert ref is not None
            self.assertEqual(ref["turn_cost_id"], tc_id, f"msg {mid} not linked")

        # Verify /on_cmd_cost routing: exact reply, timestamp reply, not_a_turn, in_progress, root reply, reply + 7d
        sent_html: list[str] = []

        async def _capture_html(tid: int, text: str, **kwargs: object) -> None:
            sent_html.append(text)

        def _make_update(mid: int, reply_to: object = None, args: list[str] | None = None) -> SimpleNamespace:
            msg = SimpleNamespace(
                message_id=mid,
                message_thread_id=42,
                text="/cost" + ((" " + " ".join(args)) if args else ""),
                caption=None,
                reply_to_message=reply_to,
                forum_topic_created=None,
                date=datetime.now(timezone.utc),
            )
            return SimpleNamespace(
                update_id=mid,
                effective_user=SimpleNamespace(id=self.bridge.config.allowed_user_id),
                effective_chat=SimpleNamespace(id=self.bridge.config.allowed_chat_id),
                effective_message=msg,
            )

        with (
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch.object(self.bridge, "_check_auth", return_value=True),
        ):
            ctx_empty = SimpleNamespace(args=[])
            ctx_7d = SimpleNamespace(args=["7d"])

            # 1. Exact linked reply
            await self.bridge._on_cmd_cost(
                _make_update(600, reply_to=SimpleNamespace(message_id=502, forum_topic_created=None, text="reply", date=datetime.now(timezone.utc))),
                ctx_empty,
            )
            self.assertIn("<b>💰 Turn Cost — Synth</b>", sent_html[-1])
            self.assertNotIn("Matched by timestamp", sent_html[-1])

            # 2. Historical unlinked message matched by timestamp
            hist_ts = latest["finished_at"] - 1.0
            self.bridge.store.record_message(550, 42, "bot", "old chunk", kind="text", full_text="old chunk", sent_at=hist_ts)
            self.bridge.store._conn.execute("UPDATE messages SET created_at = ? WHERE message_id = 550", (hist_ts,))
            self.bridge.store._conn.commit()
            await self.bridge._on_cmd_cost(
                _make_update(601, reply_to=SimpleNamespace(message_id=550, forum_topic_created=None, text="old chunk", date=datetime.now(timezone.utc))),
                ctx_empty,
            )
            self.assertIn("Matched by timestamp", sent_html[-1])

            # 3. Bridge notice -> not_a_turn
            self.bridge.store.record_message(551, 42, "bot (bridge)", "status", kind="text", full_text="status")
            await self.bridge._on_cmd_cost(
                _make_update(602, reply_to=SimpleNamespace(message_id=551, forum_topic_created=None, text="status", date=datetime.now(timezone.utc))),
                ctx_empty,
            )
            self.assertIn("not part of an agent turn", sent_html[-1])

            # 4. In-progress turn message
            st = self.bridge._get_topic_state(42)
            st.turn_busy = True
            st.active_source_msg_ids = {552}
            self.bridge.store.record_message(552, 42, "user", "running now", kind="text", full_text="running now")
            await self.bridge._on_cmd_cost(
                _make_update(603, reply_to=SimpleNamespace(message_id=552, forum_topic_created=None, text="running now", date=datetime.now(timezone.utc))),
                ctx_empty,
            )
            self.assertIn("still in progress", sent_html[-1])
            st.turn_busy = False
            st.active_source_msg_ids.clear()

            # 5. Forum topic root reply is ignored -> default window summary (Current 7d Cycle)
            reset_iso = datetime.fromtimestamp(time.time() + 3 * 86400, tz=timezone.utc).strftime(
                "%Y-%m-%dT%H:%M:%SZ"
            )
            self.bridge.store.set_weekly_quota_reset(
                group="Gemini Models",
                reset_ts=time.time() + 3 * 86400,
                reset_iso=reset_iso,
            )
            await self.bridge._on_cmd_cost(
                _make_update(604, reply_to=SimpleNamespace(message_id=42, forum_topic_created=object(), text=None, date=datetime.now(timezone.utc))),
                ctx_empty,
            )
            self.assertIn("Estimated API Cost — Current 7d Cycle", sent_html[-1])

            # 6. Reply with explicit arg -> window summary
            await self.bridge._on_cmd_cost(
                _make_update(605, reply_to=SimpleNamespace(message_id=502, forum_topic_created=None, text="reply", date=datetime.now(timezone.utc))),
                ctx_7d,
            )
            self.assertIn("Estimated API Cost — Past 7d", sent_html[-1])

    async def test_cmd_cost_cycle_expiry_projection_and_error_fallbacks(self) -> None:
        self.bridge._ensure_topic_provisioned(42, label="News")
        now_ts = time.time()
        expired_ts = now_ts - 3600.0
        expired_iso = datetime.fromtimestamp(expired_ts, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        # Turn from 2h ago (belongs to previous cycle, within 24h)
        self.bridge.store.record_turn_cost(
            thread_id=42,
            conversation_id="conv-prev",
            kind="prompt",
            model="gemini-helium-low",
            status="SUCCESS",
            duration_s=5.0,
            total_tokens=10_000,
            token_usage={"input": 8_000, "cache_read": 0, "output": 2_000, "thinking": 0, "total": 10_000},
            cost_usd={"pricing_model": "gemini-helium", "input_usd": 0.02, "cache_read_usd": 0.0, "output_usd": 0.03, "thinking_usd": 0.0, "total_usd": 0.05, "estimated": False},
            finished_at=now_ts - 7200.0,
        )

        sent_html: list[str] = []

        async def _capture_html(tid: int, text: str, **kwargs: object) -> None:
            sent_html.append(text)

        # 1. Expired cache + /usage returns None (100% remaining right after reset) -> projects forward without overwriting cache
        self.bridge.store.set_weekly_quota_reset(
            group="Gemini Models",
            reset_ts=expired_ts,
            reset_iso=expired_iso,
        )
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(
                    return_value={
                        "groups": [
                            {"name": "Gemini Models", "five_hour_pct": 100.0, "weekly_pct": 100.0, "weekly_reset": None}
                        ]
                    }
                ),
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", new=mock.AsyncMock(return_value=None)),
        ):
            await self.bridge._cmd_cost(42, "cycle")
            await self.bridge._cmd_usage(42)

        self.assertIn("No tracked turns in this window yet.", sent_html[0])
        self.assertIn("since last reset; new cycle not active yet", sent_html[0])
        # /usage right after reset still displays 24h spend + cycle $0.00
        self.assertIn("Bridge spend:</b> 24h $0.050 · cycle $0.00", sent_html[1])
        cached_after_proj = self.bridge.store.get_weekly_quota_reset()
        assert cached_after_proj is not None
        self.assertEqual(cached_after_proj["reset_iso"], expired_iso)

        # 2. Expired cache + /usage raises -> projects forward with stale fallback notice
        sent_html.clear()
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(side_effect=RuntimeError("offline")),
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", new=mock.AsyncMock(return_value=None)),
        ):
            await self.bridge._cmd_cost(42, "cycle")
        self.assertIn("estimated from cached reset; /usage unavailable", sent_html[0])
        self.assertIn("No tracked turns in this window yet.", sent_html[0])

        # 3. Expired cache + /usage returns new future reset -> updates cache and uses new cycle
        new_future_ts = now_ts + 5 * 86400
        new_future_iso = datetime.fromtimestamp(new_future_ts, tz=timezone.utc).strftime(
            "%Y-%m-%dT%H:%M:%SZ"
        )
        sent_html.clear()
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(
                    return_value={
                        "groups": [
                            {"name": "Gemini Models", "five_hour_pct": 95.0, "weekly_pct": 99.0, "weekly_reset": new_future_iso}
                        ]
                    }
                ),
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", new=mock.AsyncMock(return_value=None)),
        ):
            await self.bridge._cmd_cost(42, "")
        cached_updated = self.bridge.store.get_weekly_quota_reset()
        assert cached_updated is not None
        self.assertEqual(cached_updated["reset_iso"], new_future_iso)
        self.assertIn("$0.050 (1 turn", sent_html[0])
        self.assertNotIn("since last reset", sent_html[0])
        self.assertNotIn("estimated from cached reset", sent_html[0])

        # 4. No cache + /usage returns weekly_reset=None -> warning suggesting /cost 7d or /cost 24h
        self.bridge.store.delete_meta("weekly_quota_reset")
        sent_html.clear()
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(
                    return_value={
                        "groups": [
                            {"name": "Gemini Models", "five_hour_pct": 100.0, "weekly_pct": 100.0, "weekly_reset": None}
                        ]
                    }
                ),
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", new=mock.AsyncMock(return_value=None)),
        ):
            await self.bridge._cmd_cost(42, "")
        self.assertIn("⚠️", sent_html[0])
        self.assertIn("Try <code>/cost 7d</code> or <code>/cost 24h</code> instead.", sent_html[0])

        # 5. No cache + /usage raises -> warning suggesting /cost 7d or /cost 24h
        sent_html.clear()
        with (
            mock.patch.object(
                self.bridge.runner,
                "get_usage",
                new=mock.AsyncMock(side_effect=RuntimeError("boom")),
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.telegram.commands.send_message_safe", new=mock.AsyncMock(return_value=None)),
        ):
            await self.bridge._cmd_cost(42, "cycle")
        self.assertIn("⚠️ Failed to query agy /usage for weekly reset: boom", sent_html[0])
        self.assertIn("Try <code>/cost 7d</code> or <code>/cost 24h</code> instead.", sent_html[0])

    async def test_quota_hold_defaults_auto_resume_and_respects_manual_disarm_and_cap(self) -> None:
        from agy_bridge.agy.runner import AgyTurnResult
        from agy_bridge.core.topic_state import QueueItem, _queue_item_from_dict

        # QueueItem and deserialization default quota_auto_resume=True while preserving explicit False
        self.assertTrue(QueueItem(kind="prompt", thread_id=42, text="hi").quota_auto_resume)
        deser_default = _queue_item_from_dict(42, {"kind": "prompt", "text": "hi"})
        deser_false = _queue_item_from_dict(
            42, {"kind": "prompt", "text": "hi", "quota_auto_resume": False}
        )
        assert deser_default is not None and deser_false is not None
        self.assertTrue(deser_default.quota_auto_resume)
        self.assertFalse(deser_false.quota_auto_resume)

        self.bridge._ensure_topic_provisioned(42, label="Quota")
        self.bridge.store.set_topic_model(
            42, {"model": "gemini-helium-low", "label": "Gemini Helium Low"}
        )
        quota_res = AgyTurnResult(
            conversation_id="conv-q",
            final_text="⚠ Individual quota reached. Resets in 2m.",
            status="SUCCESS",
            duration_seconds=1.0,
            total_tokens=0,
            error=None,
            cancelled=False,
            exit_code=0,
        )
        sent_html: list[str] = []

        async def _capture_html(tid: int, text: str, **kwargs: object) -> SimpleNamespace:
            sent_html.append(text)
            return SimpleNamespace(message_id=900 + len(sent_html))

        state = self.bridge._get_topic_state(42)
        with (
            mock.patch.object(self.bridge.runner, "run_turn", new=mock.AsyncMock(return_value=quota_res)),
            mock.patch.object(
                self.bridge,
                "_check_quota_exceeded",
                new=mock.AsyncMock(return_value=("⚠ Individual quota reached.", time.time() + 120.0)),
            ),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch("agy_bridge.core.app._TurnStatusUpdater.on_progress", new=mock.AsyncMock()),
            mock.patch("agy_bridge.core.app._TurnStatusUpdater.stop", new=mock.AsyncMock()),
        ):
            # 1. Fresh turn hitting quota defaults to auto_resume=True and arms a timer
            await self.bridge._execute_agy_turn(state, "hi", "🧠 Thinking...", "(empty)", False)
            hold = self.bridge.store.get_quota_hold(42)
            assert hold is not None
            self.assertTrue(hold["auto_resume"])
            self.assertIn(42, self.bridge._quota_timers)
            self.bridge._cancel_quota_timer(42)

            # 2. Explicitly disarmed hold (quota_auto_resume=False) stays False on retry
            await self.bridge._execute_agy_turn(
                state, "hi", "🧠 Thinking...", "(empty)", False, quota_auto_resume=False
            )
            hold_off = self.bridge.store.get_quota_hold(42)
            assert hold_off is not None
            self.assertFalse(hold_off["auto_resume"])
            self.assertNotIn(42, self.bridge._quota_timers)

            # 3. Retry cap still stops auto-resume and warns the user
            await self.bridge._execute_agy_turn(
                state,
                "hi",
                "🧠 Thinking...",
                "(empty)",
                False,
                quota_auto_resume=True,
                quota_retry_count=MAX_AUTO_RESUME_ATTEMPTS,
            )
            hold_cap = self.bridge.store.get_quota_hold(42)
            assert hold_cap is not None
            self.assertFalse(hold_cap["auto_resume"])
            self.assertNotIn(42, self.bridge._quota_timers)
            self.assertIn("Automatic retries stopped after reaching the retry limit", sent_html[-1])

        if state.worker_task is not None and not state.worker_task.done():
            state.worker_task.cancel()
            await asyncio.gather(state.worker_task, return_exceptions=True)

    async def test_cmd_context_status_line_and_compact_context_persistence(self) -> None:
        from agy_bridge.agy.runner import AgyTurnResult
        from agy_bridge.telegram.commands import BOT_COMMANDS
        from agy_bridge.telegram.formatters import AcpStatusInfo

        self.assertIn("context", [c.command for c in BOT_COMMANDS])
        self.assertTrue(callable(getattr(self.bridge, "_on_cmd_context", None)))

        root = Path(self.tmp.name)
        self.bridge.runner.brain_dir = root / "brain"
        self.bridge.runner.settings_path = root / "settings.json"

        ws = self.bridge._ensure_topic_provisioned(42, label="CtxTopic")
        (ws / "AGENTS.md").write_text("r" * 4000, encoding="utf-8")
        (ws / "MEMORY.md").write_text("m" * 800, encoding="utf-8")
        self.bridge.store.set_topic_model(
            42,
            {"model": "gemini-pro-orchestrator-neon", "label": "Orchestrator (Neon)"},
        )
        sent_html: list[str] = []

        async def _capture_html(tid: int, body: str, **kwargs: object) -> None:
            sent_html.append(body)

        # Empty topic /context
        with mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html):
            await self.bridge._cmd_context(42)
        self.assertIn("No active conversation in this topic yet.", sent_html[-1])

        # Normal turn persists context_used and context_size
        cid = "conv-ctx-42"
        tfull = self.bridge.runner.brain_dir / cid / ".system_generated" / "logs" / "transcript_full.jsonl"
        tfull.parent.mkdir(parents=True, exist_ok=True)
        tfull.write_text(
            "\n".join(
                json.dumps(r)
                for r in (
                    {"step_index": 1, "type": "USER_INPUT", "content": "hello world"},
                    {
                        "step_index": 2,
                        "type": "PLANNER_RESPONSE",
                        "model": "gemini-pro-orchestrator-neon",
                        "input_tokens": 20_000,
                        "cache_read_tokens": 10_000,
                        "output_tokens": 500,
                        "content": "Hi!",
                        "tool_calls": [{"name": "run_command", "args": {"cmd": "ls"}}],
                    },
                    {"step_index": 3, "type": "GENERIC", "content": "file1 file2"},
                )
            )
            + "\n",
            encoding="utf-8",
        )
        tshort = tfull.parent / "transcript.jsonl"
        tshort.write_text(tfull.read_text(encoding="utf-8"), encoding="utf-8")

        self.bridge.store.set_conversation_id(42, cid)
        normal_res = AgyTurnResult(
            conversation_id=cid,
            final_text="done",
            status="SUCCESS",
            duration_seconds=1.5,
            total_tokens=30_500,
            error=None,
            cancelled=False,
            exit_code=0,
            model="gemini-pro-orchestrator-neon",
            context_used=30_500,
            context_size=1_048_576,
        )
        state = self.bridge._get_topic_state(42)
        with (
            mock.patch.object(self.bridge.runner, "run_turn", new=mock.AsyncMock(return_value=normal_res)),
            mock.patch.object(self.bridge, "_deliver_final_message", new=mock.AsyncMock()),
            mock.patch.object(self.bridge, "_check_quota_exceeded", new=mock.AsyncMock(return_value=None)),
            mock.patch("agy_bridge.core.app._TurnStatusUpdater.on_progress", new=mock.AsyncMock()),
            mock.patch("agy_bridge.core.app._TurnStatusUpdater.stop", new=mock.AsyncMock()),
            mock.patch.object(self.bridge, "_send_html", side_effect=_capture_html),
            mock.patch.object(self.bridge.runner, "get_cached_agy_version", new=mock.AsyncMock(return_value="1.6.7")),
            mock.patch.object(self.bridge.runner, "get_acp_status", return_value=AcpStatusInfo(enabled=True, running=False)),
        ):
            await self.bridge._execute_agy_turn(
                state,
                "hello",
                "🧠 Thinking...",
                "(empty)",
                False,
                steered=False,
                turn_kind="prompt",
            )
            row = self.bridge.store.get_topic(42)
            assert row is not None
            self.assertEqual(row["context_used"], 30_500)
            self.assertEqual(row["context_size"], 1_048_576)

            await self.bridge._cmd_status(42)
            self.assertIn("<b>Context:</b> <code>░░░░░░░░</code> 30.5K / 1.05M (3%)", sent_html[-1])

            await self.bridge._cmd_context(42)
            self.assertIn("<b>Active:</b> <b>30.5K / 1.05M</b> (2.9%)", sent_html[-1])
            self.assertIn("<code>#</code>", sent_html[-1])
            self.assertIn("<code>=</code>", sent_html[-1])
            self.assertIn("<code>+</code>", sent_html[-1])
            self.assertIn("<code>.</code>", sent_html[-1])
            self.assertIn("Total is exact from ACP", sent_html[-1])

            # Bare /compact ending on CHECKPOINT clears stale context_used while preserving size
            with tshort.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"step_index": 4, "type": "CHECKPOINT", "created_at": "2027-01-02T08:00:00Z", "output_tokens": 3_100, "content": "sum"}) + "\n")
            with tfull.open("a", encoding="utf-8") as fh:
                fh.write(json.dumps({"step_index": 4, "type": "CHECKPOINT", "created_at": "2027-01-02T08:00:00Z", "output_tokens": 3_100, "content": "sum"}) + "\n")

            compact_res = AgyTurnResult(
                conversation_id=cid,
                final_text="",
                status="SUCCESS",
                duration_seconds=3.0,
                total_tokens=250_000,
                error=None,
                cancelled=False,
                exit_code=0,
                model="gemini-pro-orchestrator-neon",
                context_used=250_000,
                context_size=1_048_576,
            )
            with (
                mock.patch.object(self.bridge.runner, "run_turn", new=mock.AsyncMock(return_value=compact_res)),
                mock.patch.object(self.bridge.runner, "clear_session_context") as mock_clear_ctx,
            ):
                await self.bridge._execute_agy_turn(
                    state,
                    "/compact",
                    "🗜 Compacting...",
                    "🗜 Compacted.",
                    False,
                    steered=False,
                    turn_kind="compact",
                )
            mock_clear_ctx.assert_called_once_with(cid, keep_size=True)
            row_after = self.bridge.store.get_topic(42)
            assert row_after is not None
            self.assertIsNone(row_after["context_used"])
            self.assertEqual(row_after["context_size"], 1_048_576)

            await self.bridge._cmd_status(42)
            self.assertIn("compacted · ~3.1K summary · 1.05M limit", sent_html[-1])

            await self.bridge._cmd_context(42)
            self.assertIn("compacted — exact count updates on next turn", sent_html[-1])


class CollectDiskUsageTest(unittest.TestCase):
    def test_filters_dedupes_sorts_and_handles_errors(self) -> None:
        partitions = [
            SimpleNamespace(device="/dev/loop0", mountpoint="/snap/core/1", fstype="squashfs"),
            SimpleNamespace(device="/dev/sr0", mountpoint="/media/cdrom0", fstype="iso9660"),
            SimpleNamespace(device="/dev/sda1", mountpoint="/boot/efi", fstype="vfat"),
            SimpleNamespace(device="/dev/sdb1", mountpoint="/snap", fstype="ext4"),
            SimpleNamespace(device="/dev/sda7", mountpoint="/var/bind/home", fstype="ext4"),
            SimpleNamespace(device="/dev/sda7", mountpoint="/home", fstype="ext4"),
            SimpleNamespace(device="/dev/nvme0n1p1", mountpoint="/data", fstype="ext4"),
            SimpleNamespace(device="/dev/sda8", mountpoint="/unreadable", fstype="ext4"),
            SimpleNamespace(device="/dev/sda6", mountpoint="/", fstype="ext4"),
        ]
        usages = {
            "/": SimpleNamespace(used=10 * 1024**3, total=40 * 1024**3, free=28 * 1024**3, percent=26.0),
            "/home": SimpleNamespace(used=3 * 1024**3, total=240 * 1024**3, free=230 * 1024**3, percent=1.5),
            "/data": SimpleNamespace(used=100 * 1024**3, total=500 * 1024**3, free=400 * 1024**3, percent=20.0),
        }

        def fake_disk_usage(mp: str) -> SimpleNamespace:
            if mp == "/unreadable":
                raise PermissionError("denied")
            if mp not in usages:
                raise AssertionError(f"unexpected usage query for {mp}")
            return usages[mp]

        with (
            mock.patch("agy_bridge.telegram.commands.psutil.disk_partitions", return_value=partitions),
            mock.patch("agy_bridge.telegram.commands.psutil.disk_usage", side_effect=fake_disk_usage),
            mock.patch("agy_bridge.telegram.commands._stat_dev", return_value=None),
        ):
            disks = collect_disk_usage()

        self.assertEqual([d.mountpoint for d in disks], ["/", "/data", "/home"])
        self.assertEqual(disks[0].used_bytes, 10 * 1024**3)
        self.assertEqual(disks[2].pct, 1.5)

    def test_falls_back_to_fallback_paths_when_partitions_empty(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            ws = Path(td) / "workspaces" / "general"
            ws.mkdir(parents=True)
            usage = SimpleNamespace(used=2 * 1024**3, total=20 * 1024**3, free=18 * 1024**3, percent=10.0)

            with (
                mock.patch("agy_bridge.telegram.commands.psutil.disk_partitions", return_value=[]),
                mock.patch("agy_bridge.telegram.commands.psutil.disk_usage", return_value=usage),
            ):
                disks = collect_disk_usage(fallback_paths=(ws, ws.parent))

        self.assertGreaterEqual(len(disks), 1)
        self.assertEqual(disks[0].mountpoint, "/")


class ModelPricingRefreshTests(unittest.TestCase):
    SAMPLE_PAYLOAD = {
        "data": [
            {
                "id": "google/gemini-helium",
                "pricing": {"prompt": "0.0000015", "completion": "0.0000075", "input_cache_read": "0.000000075"},
            },
            {
                "id": "~google/gemini-helium-latest",
                "pricing": {"prompt": "0.0000099", "completion": "0.000099"},
            },
            {
                "id": "google/gemini-helium:batch",
                "pricing": {"prompt": "0.00000075", "completion": "0.00000375"},
            },
            {
                "id": "google/gemini-4-hydrogen",
                "pricing": {"prompt": "0.0000015", "completion": "0.0000075", "input_cache_read": "0.000000075"},
            },
            {
                "id": "google/gemini-4-neon",
                "pricing": {"prompt": "0.000003", "completion": "0.000015", "input_cache_read": "0.00000015"},
            },
            {
                "id": "google/gemini-4-carbon",
                "pricing": {"prompt": "0.000004", "completion": "0.00002", "input_cache_read": "0.0000002"},
            },
            {
                "id": "anthropic/claude-sonnet-5.5",
                "pricing": {"prompt": "0.000002", "completion": "0.00001", "input_cache_read": "0.0000001"},
            },
            {
                "id": "anthropic/claude-opus-5.5",
                "pricing": {"prompt": "0.000004", "completion": "0.00002"},
            },
            {
                "id": "openai/gpt-5",
                "pricing": {"prompt": "0.000005", "completion": "0.00002"},
            },
        ]
    }

    def test_parse_openrouter_models_payload_normalizes_and_filters(self) -> None:
        from agy_bridge.agy.pricing import parse_openrouter_models_payload

        models = parse_openrouter_models_payload(self.SAMPLE_PAYLOAD)
        self.assertEqual(
            set(models.keys()),
            {
                "gemini-helium",
                "gemini-4-hydrogen",
                "gemini-4-neon",
                "gemini-4-carbon",
                "claude-sonnet-5-5",
                "claude-opus-5-5",
            },
        )
        self.assertEqual(models["gemini-helium"], {"input": 1.5, "cache_read": 0.075, "output": 7.5})
        self.assertEqual(models["claude-sonnet-5-5"], {"input": 2.0, "cache_read": 0.1, "output": 10.0})
        # Missing input_cache_read defaults to 5% of input
        self.assertEqual(models["claude-opus-5-5"], {"input": 4.0, "cache_read": 0.2, "output": 20.0})

        with self.assertRaises(ValueError):
            parse_openrouter_models_payload({"data": []})
        with self.assertRaises(ValueError):
            parse_openrouter_models_payload({"data": [{"id": "google/gemini-helium", "pricing": {"prompt": "0.0000015", "completion": "0.0000075"}}]})

    def test_refresh_model_pricing_sync_writes_cache_atomically(self) -> None:
        import io
        from agy_bridge.agy.pricing import refresh_model_pricing_sync

        raw = json.dumps(self.SAMPLE_PAYLOAD).encode("utf-8")

        class _FakeResp(io.BytesIO):
            def __enter__(self) -> "_FakeResp":
                return self

            def __exit__(self, *args: object) -> None:
                self.close()

        with tempfile.TemporaryDirectory() as td:
            cache_path = Path(td) / "model_pricing.json"
            with mock.patch("agy_bridge.agy.pricing.urllib.request.urlopen", return_value=_FakeResp(raw)):
                res = refresh_model_pricing_sync(cache_path=cache_path)
            self.assertTrue(res.ok)
            self.assertEqual(res.models_count, 6)
            self.assertIsNotNone(res.updated_at)
            doc = json.loads(cache_path.read_text(encoding="utf-8"))
            self.assertEqual(doc["units"], "usd_per_mtok")
            self.assertEqual(doc["models"]["gemini-4-neon"]["output"], 15.0)
            # Ensure no leftover temp files
            self.assertEqual([p.name for p in Path(td).iterdir()], ["model_pricing.json"])

            # Bad payload fails cleanly without overwriting existing cache
            with mock.patch("agy_bridge.agy.pricing.urllib.request.urlopen", return_value=_FakeResp(b'{"data":[]}')):
                bad_res = refresh_model_pricing_sync(cache_path=cache_path)
            self.assertFalse(bad_res.ok)
            self.assertIn("gemini-4-neon", json.loads(cache_path.read_text(encoding="utf-8"))["models"])

    def test_load_pricing_table_normalize_and_compute_token_cost(self) -> None:
        import os
        from agy_bridge.agy.pricing import (
            compute_token_cost,
            lookup_model_pricing,
            normalize_model_key,
        )

        self.assertEqual(normalize_model_key("Gemini 4 Neon (Medium)"), "gemini-4-neon-medium")
        self.assertEqual(normalize_model_key("Gemini Helium (Low)"), "gemini-helium-low")
        self.assertEqual(normalize_model_key("Gemini Neon (High)"), "gemini-4-neon-high")
        self.assertEqual(normalize_model_key("Claude Opus 5.5 (High)"), "claude-opus-5-5-high")

        with tempfile.TemporaryDirectory() as td:
            cache = Path(td) / "model_pricing.json"
            # Missing cache -> built-in fallback
            fb = lookup_model_pricing("gemini-helium-low", cache_path=cache)
            assert fb is not None
            self.assertEqual(fb[0], "gemini-helium")
            self.assertEqual(fb[1]["input"], 1.5)

            # CLI snake_case (thinking NOT double-counted)
            cli_cost = compute_token_cost(
                "gemini-4-hydrogen-medium",
                {
                    "input_tokens": 1_000_000,
                    "cache_read_tokens": 1_000_000,
                    "output_tokens": 1_000_000,
                    "thinking_tokens": 400_000,
                    "total_tokens": 2_000_000,
                },
                cache_path=cache,
            )
            assert cli_cost is not None
            self.assertFalse(cli_cost["estimated"])
            self.assertAlmostEqual(cli_cost["total_usd"], 9.075, places=6)
            self.assertAlmostEqual(cli_cost["thinking_usd"], 3.0, places=6)
            self.assertAlmostEqual(cli_cost["visible_output_usd"], 4.5, places=6)

            # ACP camelCase
            acp_cost = compute_token_cost(
                "gemini-helium-low",
                {
                    "inputTokens": 2000,
                    "cachedReadTokens": 4000,
                    "outputTokens": 100,
                    "thoughtTokens": 40,
                    "totalTokens": 2100,
                },
                cache_path=cache,
            )
            assert acp_cost is not None
            self.assertFalse(acp_cost["estimated"])
            self.assertAlmostEqual(
                acp_cost["total_usd"],
                (2000 * 1.5 + 4000 * 0.075 + 100 * 7.5) / 1e6,
                places=6,
            )

            # Orchestrator midpoint range [executor, planner]
            orch_cost = compute_token_cost(
                "gemini-pro-orchestrator-neon",
                {
                    "inputTokens": 100_000,
                    "cachedReadTokens": 200_000,
                    "outputTokens": 10_000,
                    "thoughtTokens": 4_000,
                    "totalTokens": 110_000,
                },
                model_spec={
                    "model": "gemini-pro-orchestrator-neon",
                    "orchestrator": {
                        "planner": "Gemini 4 Neon (Medium)",
                        "executor": "Gemini 4 Hydrogen (Medium)",
                    },
                },
                cache_path=cache,
            )
            assert orch_cost is not None
            self.assertTrue(orch_cost["estimated"])
            self.assertEqual(orch_cost["pricing_model"], "gemini-4-neon+gemini-4-hydrogen")
            # Hydrogen: 0.15 + 0.015 + 0.075 = 0.24; Neon: 0.30 + 0.03 + 0.15 = 0.48; Mid: 0.36
            self.assertAlmostEqual(orch_cost["min_usd"], 0.24, places=6)
            self.assertAlmostEqual(orch_cost["max_usd"], 0.48, places=6)
            self.assertAlmostEqual(orch_cost["total_usd"], 0.36, places=6)

            # Total-only legacy usage returns None
            self.assertIsNone(compute_token_cost("gemini-helium-low", {"totalTokens": 123}, cache_path=cache))

            # Cache override + mtime refresh + corrupt fallback
            cache.write_text(
                json.dumps({"models": {"gemini-helium": {"input": 1.0, "cache_read": 0.05, "output": 5.0}}}),
                encoding="utf-8",
            )
            os.utime(cache, (1_800_000_000, 1_800_000_000))
            ov = lookup_model_pricing("gemini-helium-low", cache_path=cache)
            assert ov is not None
            self.assertEqual(ov[1]["output"], 5.0)
            cache.write_text("{corrupt", encoding="utf-8")
            os.utime(cache, (1_800_000_010, 1_800_000_010))
            fb2 = lookup_model_pricing("gemini-helium-low", cache_path=cache)
            assert fb2 is not None
            self.assertEqual(fb2[1]["output"], 7.5)


if __name__ == "__main__":
    unittest.main()
