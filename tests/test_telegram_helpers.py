"""Unit tests for tg_helpers.py."""

from __future__ import annotations

import sys
import tempfile
import unittest
import xml.etree.ElementTree as ET
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

BRIDGE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BRIDGE_DIR))
TESTS_DIR = Path(__file__).resolve().parent
if str(TESTS_DIR) not in sys.path:
    sys.path.insert(0, str(TESTS_DIR))
from _test_logging import configure_test_logging  # noqa: E402

configure_test_logging()

from agy_bridge.telegram import helpers as tg_helpers  # noqa: E402
from telegram.error import BadRequest, NetworkError, RetryAfter, TimedOut  # noqa: E402
from agy_bridge.telegram.helpers import (  # noqa: E402
    MAX_BOT_FILE_BYTES,
    MAX_PHOTO_BYTES,
    chat_action_thread_kwargs,
    clear_retry_cooldown,
    copy_messages_safe,
    create_forum_topic_safe,
    delete_messages_safe,
    edit_message_safe,
    extract_message_metadata,
    extract_message_text,
    extract_quote_text,
    format_exception_text,
    infer_artifact_kind,
    markdown_to_telegram_html,
    render_message_entities,
    send_artifact_safe,
    send_message_safe,
    split_text,
    thread_kwargs,
)

_ALLOWED_TG_TAGS = {"root", "b", "i", "u", "s", "code", "pre", "a", "blockquote", "tg-spoiler"}


class TgHelpersTest(unittest.IsolatedAsyncioTestCase):
    def _assert_valid_tg_html(self, rendered: str) -> ET.Element:
        try:
            root = ET.fromstring(f"<root>{rendered}</root>")
        except ET.ParseError as exc:
            self.fail(f"Invalid Telegram HTML XML ({exc}):\n{rendered}")
        for el in root.iter():
            self.assertIn(el.tag, _ALLOWED_TG_TAGS, f"Unsupported tag <{el.tag}> in:\n{rendered}")
        return root

    def test_thread_kwargs_omits_general(self) -> None:
        self.assertEqual(thread_kwargs(None), {})
        self.assertEqual(thread_kwargs(0), {})
        self.assertEqual(thread_kwargs(1), {})
        self.assertEqual(thread_kwargs(42), {"message_thread_id": 42})

    def test_chat_action_thread_kwargs_keeps_general(self) -> None:
        self.assertEqual(chat_action_thread_kwargs(None), {})
        self.assertEqual(chat_action_thread_kwargs(0), {})
        self.assertEqual(chat_action_thread_kwargs(1), {"message_thread_id": 1})
        self.assertEqual(chat_action_thread_kwargs(42), {"message_thread_id": 42})

    def test_markdown_to_telegram_html(self) -> None:
        src = (
            "Hello **bold** and *italic* with `<tag>` & "
            "[link](https://example.com?a=1&b=2) and "
            "[report.md](file:///home/agy/report.md)\n"
            "```py\nx = 1 < 2\n```"
        )
        out = markdown_to_telegram_html(src)
        self._assert_valid_tg_html(out)
        self.assertIn("<b>bold</b>", out)
        self.assertIn("<i>italic</i>", out)
        self.assertIn("<code>&lt;tag&gt;</code>", out)
        self.assertIn('<a href="https://example.com?a=1&amp;b=2">link</a>', out)
        self.assertIn("<code>report.md</code>", out)
        self.assertNotIn("file://", out)
        self.assertIn('<pre><code class="language-py">x = 1 &lt; 2</code></pre>', out)

    def test_double_backtick_and_inline_code_edge_cases(self) -> None:
        src = (
            "I've also updated `` `MEMORY.md` ``.\n"
            "Documented both changes in `` `README.md` `` and added "
            '`"deploy": "./scripts/deploy.sh"` to `` `package.json` ``.\n'
            "Plain double: ``plain_double`` and literal tick: ``a ` b``."
        )
        out = markdown_to_telegram_html(src)
        self._assert_valid_tg_html(out)
        self.assertIn("<code>MEMORY.md</code>", out)
        self.assertIn("<code>README.md</code>", out)
        self.assertIn("<code>package.json</code>", out)
        self.assertIn("<code>&quot;deploy&quot;: &quot;./scripts/deploy.sh&quot;</code>", out)
        self.assertIn("<code>plain_double</code>", out)
        self.assertIn("<code>a ` b</code>", out)
        self.assertNotIn("<code> </code>", out)
        self.assertNotIn("``", out)

    def test_supported_1to1_features_and_disallowed_passthrough(self) -> None:
        src = "\n".join(
            [
                "**Section Header**",
                "Inline: **bold1**, __bold2__, *italic1*, _italic2_, ***both***, ~~strike~~, ||secret||",
                "Identifiers untouched: snake_case_identifier, a_b_c, 2 * 3 * 4, \\*escaped\\* and \\_escaped\\_",
                "Links: [**Bold** `code` Link](https://example.com/path_(1)?x=1&y=2), bare https://example.com/a_b_c.",
                "",
                "- Top dash item",
                "  * Nested star item",
                "+ Top plus item",
                "- [ ] Open task",
                "- [x] Done task with **bold**",
                "1. First ordered",
                "2. Second ordered",
                "",
                "> Quote line 1",
                "> Quote **bold** and `code`",
                "",
                "```",
                "plain fenced <block> & more",
                "```",
                "",
                "~~~bash",
                "echo $HOME",
                "~~~",
                "",
                "# Disallowed Heading",
                "---",
                "| Name | Val |",
                "| --- | --- |",
                "| A | B |",
                "Rel link: [rel](./notes.md)",
            ]
        )
        out = markdown_to_telegram_html(src)
        self._assert_valid_tg_html(out)

        # Supported 1:1 formatting + bullet/task lists
        self.assertIn("<b>Section Header</b>", out)
        self.assertIn("<b>bold1</b>", out)
        self.assertIn("<b>bold2</b>", out)
        self.assertIn("<i>italic1</i>", out)
        self.assertIn("<i>italic2</i>", out)
        self.assertIn("<b><i>both</i></b>", out)
        self.assertIn("<s>strike</s>", out)
        self.assertIn("<tg-spoiler>secret</tg-spoiler>", out)

        self.assertIn("snake_case_identifier", out)
        self.assertNotIn("<i>case</i>", out)
        self.assertIn("2 * 3 * 4", out)
        self.assertIn("*escaped*", out)
        self.assertIn("_escaped_", out)

        self.assertIn(
            '<a href="https://example.com/path_(1)?x=1&amp;y=2"><b>Bold</b> <code>code</code> Link</a>',
            out,
        )
        self.assertIn("https://example.com/a_b_c.", out)
        self.assertNotIn("<i>b</i>", out)

        self.assertIn("• Top dash item", out)
        self.assertIn("  ◦ Nested star item", out)
        self.assertIn("• Top plus item", out)
        self.assertIn("⬜ Open task", out)
        self.assertIn("✅ Done task with <b>bold</b>", out)
        self.assertIn("1. First ordered", out)
        self.assertIn("2. Second ordered", out)

        self.assertIn("<blockquote>Quote line 1\nQuote <b>bold</b> and <code>code</code></blockquote>", out)
        self.assertIn("<pre><code>plain fenced &lt;block&gt; &amp; more</code></pre>", out)
        self.assertIn('<pre><code class="language-bash">echo $HOME</code></pre>', out)

        # Disallowed syntax is NOT silently rewritten into HTML/boxwork
        self.assertIn("# Disallowed Heading", out)
        self.assertNotIn("<b>Disallowed Heading</b>", out)
        self.assertIn("\n---\n", out)
        self.assertNotIn("──────────", out)
        self.assertIn("| Name | Val |", out)
        self.assertIn("Rel link: [rel](./notes.md)", out)
        self.assertNotIn("<code>rel</code>", out)

    def test_nested_and_malformed_overlapping_html_always_valid(self) -> None:
        samples = [
            "**bold *italic* `code`**",
            "**bold *overlap** end*",
            "~~strike **overlap~~ end**",
            "[`code.md`](file:///tmp/code.md)",
            "`` `unclosed_or_single",
            "*(see https://example.com/foo_bar)*",
        ]
        for s in samples:
            out = markdown_to_telegram_html(s)
            self._assert_valid_tg_html(out)
        self.assertIn("<b>bold <i>italic</i> <code>code</code></b>", markdown_to_telegram_html(samples[0]))
        self.assertEqual("<code>code.md</code>", markdown_to_telegram_html(samples[3]))

    def test_nested_emphasis_parentheses_and_mixed_delimiters(self) -> None:
        cases = [
            ("*(got **more** novel!)*", "<i>(got <b>more</b> novel!)</i>"),
            (
                "*(Hybrid note: uses **`0.71%` quota** and **`$0.85/wk`**.)*",
                "<i>(Hybrid note: uses <b><code>0.71%</code> quota</b> and <b><code>$0.85/wk</code></b>.)</i>",
            ),
            ("*(**like this**)*", "<i>(<b>like this</b>)</i>"),
            ("*(**(like this)**)*", "<i>(<b>(like this)</b>)</i>"),
            ("**(like this)**", "<b>(like this)</b>"),
            ("*(like this)*", "<i>(like this)</i>"),
            (
                "**Usborne — *Little Children's Dot-to-Dot Book***",
                "<b>Usborne — <i>Little Children&#x27;s Dot-to-Dot Book</i></b>",
            ),
            (
                "***Play Smart Mighty Mazes* (5+)**",
                "<b><i>Play Smart Mighty Mazes</i> (5+)</b>",
            ),
            ("**a*b*c**", "<b>a<i>b</i>c</b>"),
            ("_(got **more** novel!)_", "<i>(got <b>more</b> novel!)</i>"),
            ("~~strike **bold**~~", "<s>strike <b>bold</b></s>"),
            (
                "||secret **bold** *italic*||",
                "<tg-spoiler>secret <b>bold</b> <i>italic</i></tg-spoiler>",
            ),
        ]
        for src, expected in cases:
            out = markdown_to_telegram_html(src)
            self._assert_valid_tg_html(out)
            self.assertEqual(out, expected, f"Failed for input: {src!r}")

    def test_split_text_boundaries_and_code_fences(self) -> None:
        self.assertEqual(split_text("   "), [])
        self.assertEqual(split_text("short", max_len=100), ["short"])
        para = ("A" * 60) + "\n\n" + ("B" * 60)
        self.assertEqual(split_text(para, max_len=70), ["A" * 60, "B" * 60])
        hard = "X" * 25
        self.assertEqual(split_text(hard, max_len=10), ["X" * 10, "X" * 10, "X" * 5])

        big_code = "```python\n" + "\n".join(f"line_{i} = {i}" for i in range(30)) + "\n```"
        chunks = split_text(big_code, max_len=120)
        self.assertGreater(len(chunks), 1)
        for ch in chunks:
            self.assertLessEqual(len(ch), 120)
            html_chunk = markdown_to_telegram_html(ch)
            self._assert_valid_tg_html(html_chunk)
            self.assertIn('<pre><code class="language-python">', html_chunk)

    async def test_send_and_edit_message_safe_fallbacks(self) -> None:
        bot = SimpleNamespace()
        bot.send_message = AsyncMock(
            side_effect=[BadRequest("Can't parse entities"), "ok_msg"]
        )
        res = await send_message_safe(bot, -1001, 1, "<b>bad", parse_mode="HTML")
        self.assertEqual(res, "ok_msg")
        self.assertNotIn("message_thread_id", bot.send_message.call_args_list[0].kwargs)
        self.assertNotIn("parse_mode", bot.send_message.call_args_list[1].kwargs)

        bot.edit_message_text = AsyncMock(side_effect=BadRequest("Message is not modified"))
        self.assertIsNone(await edit_message_safe(bot, -1001, 5, "same"))

        bot.edit_message_text = AsyncMock(
            side_effect=[BadRequest("Can't parse entities"), "edited"]
        )
        self.assertEqual(
            await edit_message_safe(bot, -1001, 5, "<b>bad", parse_mode="HTML"),
            "edited",
        )

    async def test_send_artifact_safe_routing_and_limits(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            png = root / "chart.png"
            png.write_bytes(b"PNGDATA")
            pdf = root / "report.pdf"
            pdf.write_bytes(b"%PDF")

            bot = SimpleNamespace(
                send_photo=AsyncMock(return_value=True),
                send_audio=AsyncMock(return_value=True),
                send_document=AsyncMock(return_value=True),
            )
            self.assertEqual(await send_artifact_safe(bot, -1001, 1, png), "photo")
            self.assertEqual(await send_artifact_safe(bot, -1001, 42, pdf), "document")
            self.assertEqual(bot.send_document.call_args.kwargs["message_thread_id"], 42)

            mp3 = root / "track.mp3"
            mp3.write_bytes(b"ID3DATA")
            self.assertEqual(await send_artifact_safe(bot, -1001, 1, mp3), "audio")
            self.assertEqual(bot.send_audio.await_count, 1)

            # Audio BadRequest falls back to document
            bot.send_audio = AsyncMock(side_effect=BadRequest("VOICE_MESSAGES_FORBIDDEN"))
            bot.send_document = AsyncMock(return_value=True)
            self.assertEqual(await send_artifact_safe(bot, -1001, 1, mp3), "document")

            # Photo BadRequest falls back to document
            bot.send_photo = AsyncMock(side_effect=BadRequest("PHOTO_INVALID_DIMENSIONS"))
            bot.send_document = AsyncMock(return_value=True)
            self.assertEqual(await send_artifact_safe(bot, -1001, 42, png), "document")

            # >10MB image uses document directly
            big_png = root / "huge.png"
            with big_png.open("wb") as fh:
                fh.truncate(MAX_PHOTO_BYTES + 1)
            bot.send_photo.reset_mock()
            self.assertEqual(await send_artifact_safe(bot, -1001, 42, big_png), "document")
            bot.send_photo.assert_not_called()

            # >50MB raises ValueError
            too_big = root / "giant.zip"
            with too_big.open("wb") as fh:
                fh.truncate(MAX_BOT_FILE_BYTES + 1)
            with self.assertRaises(ValueError):
                await send_artifact_safe(bot, -1001, 42, too_big)

    async def test_retry_after_handling_for_send_edit_and_artifact(self) -> None:
        from datetime import timedelta

        clear_retry_cooldown()
        try:
            bot = SimpleNamespace()
            bot.send_message = AsyncMock(
                side_effect=[RetryAfter(0.01), RetryAfter(timedelta(seconds=0.01)), "ok_after_flood"]
            )
            res = await send_message_safe(bot, -1001, 1, "hi", parse_mode=None)
            self.assertEqual(res, "ok_after_flood")
            self.assertEqual(bot.send_message.await_count, 3)

            # Non-critical status edit backs off cleanly on RetryAfter and skips during cooldown.
            bot.edit_message_text = AsyncMock(side_effect=[RetryAfter(0.05), "should_skip", "ok_edit"])
            self.assertIsNone(await edit_message_safe(bot, -1001, 5, "s1", retry_on_flood=False))
            self.assertIsNone(await edit_message_safe(bot, -1001, 5, "s2", retry_on_flood=False))
            self.assertEqual(bot.edit_message_text.await_count, 1)

            # Critical edit waits out cooldown and retries.
            res_edit = await edit_message_safe(bot, -1001, 5, "final", retry_on_flood=True)
            self.assertEqual(res_edit, "should_skip")

            with tempfile.TemporaryDirectory() as td:
                pdf = Path(td) / "a.pdf"
                pdf.write_bytes(b"%PDF")
                bot.send_document = AsyncMock(side_effect=[RetryAfter(0.01), SimpleNamespace(message_id=7)])
                self.assertEqual(await send_artifact_safe(bot, -1001, 42, pdf), "document")
                self.assertEqual(bot.send_document.await_count, 2)
        finally:
            clear_retry_cooldown()

    async def test_create_forum_topic_safe_validation_and_retry(self) -> None:
        clear_retry_cooldown()
        try:
            bot = SimpleNamespace()
            with self.assertRaises(ValueError):
                await create_forum_topic_safe(bot, -1001, "   ")
            with self.assertRaises(ValueError):
                await create_forum_topic_safe(bot, -1001, "x" * 129)

            created = SimpleNamespace(message_thread_id=777, name="My Topic")
            bot.create_forum_topic = AsyncMock(side_effect=[RetryAfter(0.01), created])
            res = await create_forum_topic_safe(
                bot, -1001, "  My Topic  ", icon_color=7322096
            )
            self.assertIs(res, created)
            self.assertEqual(bot.create_forum_topic.await_count, 2)
            self.assertEqual(
                bot.create_forum_topic.call_args.kwargs,
                {"chat_id": -1001, "name": "My Topic", "icon_color": 7322096},
            )
        finally:
            clear_retry_cooldown()

    async def test_copy_and_delete_messages_safe_batching_and_retry(self) -> None:
        clear_retry_cooldown()
        try:
            bot = SimpleNamespace()
            with self.assertRaises(ValueError):
                await copy_messages_safe(bot, -1001, -1001, [])
            with self.assertRaises(ValueError):
                await copy_messages_safe(bot, -1001, -1001, [0])
            with self.assertRaises(ValueError):
                await copy_messages_safe(bot, -1001, -1001, [-5])
            with self.assertRaises(ValueError):
                await delete_messages_safe(bot, -1001, [])
            with self.assertRaises(ValueError):
                await delete_messages_safe(bot, -1001, [0])
            with self.assertRaises(ValueError):
                await delete_messages_safe(bot, -1001, [-5])

            # copy_messages_safe: dedup/sort + RetryAfter + #General thread_id omission
            bot.copy_messages = AsyncMock(
                side_effect=[
                    RetryAfter(0.01),
                    (SimpleNamespace(message_id=101), SimpleNamespace(message_id=102)),
                ]
            )
            copied_general = await copy_messages_safe(bot, -1001, -1001, [5, 2, 5], thread_id=1)
            self.assertEqual(copied_general, [101, 102])
            self.assertEqual(bot.copy_messages.await_count, 2)
            kw_gen = bot.copy_messages.call_args.kwargs
            self.assertEqual(kw_gen["message_ids"], [2, 5])
            self.assertNotIn("message_thread_id", kw_gen)

            # copy_messages_safe: topic thread_id + batching >100
            bot.copy_messages = AsyncMock(
                side_effect=[
                    tuple(SimpleNamespace(message_id=1000 + i) for i in range(100)),
                    tuple(SimpleNamespace(message_id=1100 + i) for i in range(5)),
                ]
            )
            copied_batched = await copy_messages_safe(
                bot, -1001, -1001, list(range(1, 106)), thread_id=353, disable_notification=True
            )
            self.assertEqual(len(copied_batched), 105)
            self.assertEqual(bot.copy_messages.await_count, 2)
            self.assertEqual(len(bot.copy_messages.call_args_list[0].kwargs["message_ids"]), 100)
            self.assertEqual(len(bot.copy_messages.call_args_list[1].kwargs["message_ids"]), 5)
            self.assertEqual(bot.copy_messages.call_args_list[0].kwargs["message_thread_id"], 353)
            self.assertTrue(bot.copy_messages.call_args_list[0].kwargs["disable_notification"])

            # delete_messages_safe: dedup/sort + RetryAfter + batching >100
            bot.delete_messages = AsyncMock(side_effect=[RetryAfter(0.01), True, True])
            deleted = await delete_messages_safe(
                bot, -1001, [105, *range(1, 106), 1]
            )
            self.assertEqual(deleted, 105)
            self.assertEqual(bot.delete_messages.await_count, 3)
            self.assertEqual(len(bot.delete_messages.call_args_list[0].kwargs["message_ids"]), 100)
            self.assertEqual(len(bot.delete_messages.call_args_list[1].kwargs["message_ids"]), 100)
            self.assertEqual(len(bot.delete_messages.call_args_list[2].kwargs["message_ids"]), 5)
        finally:
            clear_retry_cooldown()

    async def test_transient_network_and_timeout_retries(self) -> None:
        clear_retry_cooldown()
        sleep_mock = AsyncMock()
        try:
            with patch.object(tg_helpers, "_sleep", sleep_mock):
                # 1. Critical send recovers from NetworkError + TimedOut with exponential backoff.
                bot = SimpleNamespace()
                bot.send_message = AsyncMock(
                    side_effect=[NetworkError("httpx.ConnectError: "), TimedOut(), "ok"]
                )
                res = await send_message_safe(bot, -1001, 1, "hi", parse_mode=None)
                self.assertEqual(res, "ok")
                self.assertEqual(bot.send_message.await_count, 3)
                self.assertEqual([c.args[0] for c in sleep_mock.call_args_list], [0.5, 1.0])

                # 2. Critical send raises noisily after 4 consecutive NetworkErrors (1 + 3 retries).
                sleep_mock.reset_mock()
                bot.send_message = AsyncMock(
                    side_effect=[NetworkError(f"err{i}") for i in range(4)]
                )
                with self.assertRaises(NetworkError):
                    await send_message_safe(bot, -1001, 1, "hi", parse_mode=None)
                self.assertEqual(bot.send_message.await_count, 4)
                self.assertEqual(
                    [c.args[0] for c in sleep_mock.call_args_list], [0.5, 1.0, 2.0]
                )

                # 3. Non-critical edit retries once on NetworkError, then raises on second failure.
                sleep_mock.reset_mock()
                bot.edit_message_text = AsyncMock(
                    side_effect=[NetworkError("blip"), "ok"]
                )
                res_edit = await edit_message_safe(
                    bot, -1001, 5, "s1", retry_on_flood=False
                )
                self.assertEqual(res_edit, "ok")
                self.assertEqual(bot.edit_message_text.await_count, 2)
                self.assertEqual([c.args[0] for c in sleep_mock.call_args_list], [0.5])

                sleep_mock.reset_mock()
                bot.edit_message_text = AsyncMock(
                    side_effect=[NetworkError("blip1"), NetworkError("blip2")]
                )
                with self.assertRaises(NetworkError):
                    await edit_message_safe(bot, -1001, 5, "s2", retry_on_flood=False)
                self.assertEqual(bot.edit_message_text.await_count, 2)
                self.assertEqual([c.args[0] for c in sleep_mock.call_args_list], [0.5])

                # 4. BadRequest (a NetworkError subclass in PTB) is not retried as a network error.
                sleep_mock.reset_mock()
                bot.send_message = AsyncMock(side_effect=BadRequest("Chat not found"))
                with self.assertRaises(BadRequest):
                    await send_message_safe(bot, -1001, 1, "hi", parse_mode=None)
                self.assertEqual(bot.send_message.await_count, 1)
                sleep_mock.assert_not_called()

                # 5. send_artifact_safe re-opens the file from byte 0 on retry.
                sleep_mock.reset_mock()
                seen_payloads: list[bytes] = []

                async def _doc_side_effect(**kwargs: object) -> SimpleNamespace:
                    fh = kwargs["document"]
                    seen_payloads.append(fh.read())  # type: ignore[attr-defined]
                    if len(seen_payloads) == 1:
                        raise NetworkError("httpx.ConnectError: ")
                    return SimpleNamespace(message_id=99)

                with tempfile.TemporaryDirectory() as td:
                    pdf = Path(td) / "report.pdf"
                    pdf.write_bytes(b"%PDF-1.4")
                    bot.send_document = AsyncMock(side_effect=_doc_side_effect)
                    kind = await send_artifact_safe(bot, -1001, 42, pdf)
                self.assertEqual(kind, "document")
                self.assertEqual(seen_payloads, [b"%PDF-1.4", b"%PDF-1.4"])
                self.assertEqual([c.args[0] for c in sleep_mock.call_args_list], [0.5])

                # 6. create_forum_topic_safe recovers from a transient TimedOut.
                sleep_mock.reset_mock()
                created = SimpleNamespace(message_thread_id=888, name="Topic")
                bot.create_forum_topic = AsyncMock(side_effect=[TimedOut(), created])
                res_topic = await create_forum_topic_safe(bot, -1001, "Topic")
                self.assertIs(res_topic, created)
                self.assertEqual(bot.create_forum_topic.await_count, 2)
                self.assertEqual([c.args[0] for c in sleep_mock.call_args_list], [0.5])
        finally:
            clear_retry_cooldown()

    def test_infer_artifact_kind_and_extract_message_metadata(self) -> None:
        self.assertEqual(infer_artifact_kind(Path("pic.PNG")), "photo")
        self.assertEqual(infer_artifact_kind(Path("cover.webp")), "photo")
        self.assertEqual(infer_artifact_kind(Path("track.mp3")), "audio")
        self.assertEqual(infer_artifact_kind(Path("clip.M4A")), "audio")
        self.assertEqual(infer_artifact_kind(Path("report.pdf")), "document")

        empty_meta = extract_message_metadata(None, fallback_filename="fallback.txt")
        self.assertEqual(empty_meta["kind"], "text")
        self.assertEqual(empty_meta["filename"], "fallback.txt")
        self.assertIsNone(empty_meta["sent_at"])

        bare_meta = extract_message_metadata(SimpleNamespace(message_id=1))
        self.assertEqual(bare_meta["kind"], "text")
        self.assertIsNone(bare_meta["filename"])

        dt_sent = datetime(2026, 12, 1, 10, 0, 0, tzinfo=timezone.utc)
        dt_edit = datetime(2026, 12, 1, 10, 5, 0, tzinfo=timezone.utc)
        text_msg = SimpleNamespace(
            text="  Hello\nWorld  ",
            photo=(),
            date=dt_sent,
            edit_date=dt_edit,
        )
        tmeta = extract_message_metadata(text_msg)
        self.assertEqual(tmeta["kind"], "text")
        self.assertEqual(tmeta["full_text"], "Hello\nWorld")
        self.assertEqual(tmeta["sent_at"], dt_sent.timestamp())
        self.assertEqual(tmeta["edited_at"], dt_edit.timestamp())

        audio_msg = SimpleNamespace(
            audio=SimpleNamespace(file_name="01.mp3"),
            photo=(),
            caption="  Track 1  ",
            media_group_id="grp-1",
            date=1700000000,
        )
        ameta = extract_message_metadata(audio_msg)
        self.assertEqual(ameta["kind"], "audio")
        self.assertEqual(ameta["filename"], "01.mp3")
        self.assertEqual(ameta["media_group_id"], "grp-1")
        self.assertEqual(ameta["full_text"], "Track 1")
        self.assertEqual(ameta["sent_at"], 1700000000.0)

        photo_msg = SimpleNamespace(photo=[SimpleNamespace(file_id="p1")], caption=None)
        pmeta = extract_message_metadata(photo_msg, fallback_filename="snap.png")
        self.assertEqual(pmeta["kind"], "photo")
        self.assertEqual(pmeta["filename"], "snap.png")

        voice_msg = SimpleNamespace(voice=SimpleNamespace(file_id="v1"))
        self.assertEqual(extract_message_metadata(voice_msg)["kind"], "voice")

        sticker_msg = SimpleNamespace(sticker=SimpleNamespace(file_id="s1", emoji="🔥"))
        self.assertEqual(extract_message_metadata(sticker_msg)["kind"], "sticker")
        vnote_msg = SimpleNamespace(video_note=SimpleNamespace(file_id="vn1", duration=7))
        self.assertEqual(extract_message_metadata(vnote_msg)["kind"], "video_note")
        venue_msg = SimpleNamespace(
            venue=SimpleNamespace(title="Cafe", address="1 Main St"),
            location=SimpleNamespace(latitude=32.0, longitude=34.0),
        )
        self.assertEqual(extract_message_metadata(venue_msg)["kind"], "venue")
        loc_msg = SimpleNamespace(location=SimpleNamespace(latitude=32.0, longitude=34.0))
        self.assertEqual(extract_message_metadata(loc_msg)["kind"], "location")
        self.assertEqual(
            extract_message_metadata(SimpleNamespace(poll=SimpleNamespace(id="p1")))["kind"],
            "poll",
        )
        self.assertEqual(
            extract_message_metadata(SimpleNamespace(checklist=SimpleNamespace(title="Todos")))["kind"],
            "checklist",
        )
        self.assertEqual(
            extract_message_metadata(SimpleNamespace(dice=SimpleNamespace(emoji="🎲", value=6)))["kind"],
            "dice",
        )
        self.assertEqual(
            extract_message_metadata(SimpleNamespace(forum_topic_closed=SimpleNamespace()))["kind"],
            "service",
        )

    def test_render_message_entities_and_extract_text(self) -> None:
        # Plain text and auto-detected entities remain verbatim.
        plain = "Use /status @alice https://example.com"
        plain_ents = [
            SimpleNamespace(type="bot_command", offset=4, length=7),
            SimpleNamespace(type="mention", offset=12, length=6),
            SimpleNamespace(type="url", offset=19, length=19),
        ]
        self.assertEqual(render_message_entities(plain, plain_ents), plain)

        # UTF-16 offset handling across surrogate-pair emoji ("👍" = 2 UTF-16 units) and Hebrew.
        text_u16 = "👍 שלום link here"
        off_link = len("👍 שלום ".encode("utf-16-le")) // 2
        rendered_u16 = render_message_entities(
            text_u16,
            [
                SimpleNamespace(
                    type="text_link",
                    offset=off_link,
                    length=4,
                    url="https://example.org/docs",
                )
            ],
        )
        self.assertEqual(rendered_u16, "👍 שלום [link](https://example.org/docs) here")

        # Bold wrapping text_link, spoiler, strikethrough, text_mention, code, pre, blockquote.
        sample = "See guide by Bob | secret | old | code()\nprint(1)\nquoted line"
        def _u16(sub: str) -> tuple[int, int]:
            idx = sample.index(sub)
            return (
                len(sample[:idx].encode("utf-16-le")) // 2,
                len(sub.encode("utf-16-le")) // 2,
            )

        ents = [
            SimpleNamespace(type="bold", offset=_u16("See guide")[0], length=_u16("See guide")[1]),
            SimpleNamespace(
                type="text_link",
                offset=_u16("guide")[0],
                length=_u16("guide")[1],
                url="https://example.com/guide",
            ),
            SimpleNamespace(
                type="text_mention",
                offset=_u16("Bob")[0],
                length=_u16("Bob")[1],
                user=SimpleNamespace(id=777, username="bob_u"),
            ),
            SimpleNamespace(type="spoiler", offset=_u16("secret")[0], length=_u16("secret")[1]),
            SimpleNamespace(type="strikethrough", offset=_u16("old")[0], length=_u16("old")[1]),
            SimpleNamespace(type="code", offset=_u16("code()")[0], length=_u16("code()")[1]),
            SimpleNamespace(
                type="pre",
                offset=_u16("print(1)")[0],
                length=_u16("print(1)")[1],
                language="python",
            ),
            SimpleNamespace(
                type="expandable_blockquote",
                offset=_u16("quoted line")[0],
                length=_u16("quoted line")[1],
            ),
        ]
        out = render_message_entities(sample, ents)
        self.assertIn("**See [guide](https://example.com/guide)**", out)
        self.assertIn("Bob (@bob_u, user_id=777)", out)
        self.assertIn("||secret||", out)
        self.assertIn("~~old~~", out)
        self.assertIn("`code()`", out)
        self.assertIn("```python\nprint(1)\n```", out)
        self.assertIn("> quoted line", out)

        # Caption entities and quote entities extract cleanly.
        cap_msg = SimpleNamespace(
            caption="Read spec now",
            caption_entities=[
                SimpleNamespace(type="text_link", offset=5, length=4, url="https://spec.dev")
            ],
            quote=SimpleNamespace(
                text="spec snippet",
                entities=[
                    SimpleNamespace(type="text_link", offset=0, length=4, url="https://spec.dev")
                ],
            ),
        )
        self.assertEqual(extract_message_text(cap_msg), "Read [spec](https://spec.dev) now")
        self.assertEqual(extract_quote_text(cap_msg), "[spec](https://spec.dev) snippet")
        self.assertEqual(
            extract_message_metadata(cap_msg)["full_text"],
            "Read [spec](https://spec.dev) now",
        )

    def test_format_exception_text(self) -> None:
        self.assertEqual(format_exception_text(RuntimeError("boom")), "boom")
        self.assertEqual(format_exception_text(TimeoutError()), "TimeoutError")
        self.assertEqual(format_exception_text(RuntimeError("   ")), "RuntimeError")
        try:
            try:
                raise OSError("disk full")
            except OSError as inner:
                raise TimeoutError() from inner
        except TimeoutError as wrapped:
            self.assertEqual(format_exception_text(wrapped), "TimeoutError: disk full")


if __name__ == "__main__":
    unittest.main()
