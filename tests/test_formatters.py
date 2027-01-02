"""Unit tests for formatters.py (status, usage, model selection, resolution)."""

from __future__ import annotations

import os
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

BRIDGE_DIR = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BRIDGE_DIR))

from agy_bridge.core.config import BridgeConfig  # noqa: E402
from agy_bridge.telegram.formatters import (  # noqa: E402
    WEEKLY_QUOTA_INTERVAL_SECONDS,
    AcpStatusInfo,
    DiskUsage,
    build_weekly_quota_cycle,
    describe_watchdog_bootstatus,
    extract_inline_runtime_error,
    extract_weekly_reset_from_usage,
    find_depleted_quota,
    format_cost_html,
    format_cost_model_name,
    format_duration_str,
    format_pending_reactions_context,
    format_reboot_notice_html,
    format_relative_reset,
    format_reset_time,
    format_size,
    format_status_html,
    format_tokens_short,
    format_turn_cost_html,
    format_turn_error_markdown,
    format_turn_interval,
    format_usage_html,
    format_usd,
    format_weekly_cycle_subtitle,
    format_weekly_reset,
    is_stale_model_error_text,
    progress_bar,
    project_weekly_quota_cycle,
    read_boot_id,
    read_git_rev,
    read_watchdog_bootstatus,
    resolve_model_label,
    select_default_model_from_usage,
)


class FormattersAndModelsTest(unittest.TestCase):
    def _cfg(self, threshold: float = 20.0) -> BridgeConfig:
        with tempfile.TemporaryDirectory() as td:
            env = Path(td) / "bridge.env"
            env.write_text(
                "TELEGRAM_BOT_TOKEN=1:A\nALLOWED_USER_ID=1\nALLOWED_CHAT_ID=-1002\n",
                encoding="utf-8",
            )
            saved = {k: os.environ.pop(k) for k in ("TELEGRAM_BOT_TOKEN", "ALLOWED_USER_ID", "ALLOWED_CHAT_ID") if k in os.environ}
            try:
                cfg = BridgeConfig.from_env(env_file=env, config_file=Path(td) / "missing.json")
            finally:
                os.environ.update(saved)
        cfg.low_quota_threshold_percent = threshold
        return cfg

    def test_progress_bar_size_and_reset_time(self) -> None:
        self.assertEqual(progress_bar(0, width=5), "░░░░░")
        self.assertEqual(progress_bar(100, width=5), "▓▓▓▓▓")
        self.assertEqual(progress_bar(50, width=4), "▓▓░░")
        self.assertEqual(format_size(500), "500 B")
        self.assertEqual(format_size(2048), "2.0 KB")
        self.assertEqual(format_size(3 * 1024 * 1024), "3.0 MB")
        self.assertEqual(format_reset_time(None), "—")
        self.assertIn("UTC", format_reset_time("2026-11-30T20:48:41Z"))
        self.assertEqual(format_reset_time("raw-string"), "raw-string")
        same_day = datetime(2026, 11, 24, 10, 0, 0, tzinfo=timezone.utc)
        self.assertEqual(
            format_reset_time("2026-11-24T20:48:41Z", now=same_day, always_include_date=True),
            "Nov 24 20:48 UTC",
        )

    def test_format_relative_reset(self) -> None:
        now = datetime(2026, 11, 24, 19, 20, 0, tzinfo=timezone.utc)
        self.assertEqual(format_relative_reset(None, now=now), "—")
        self.assertEqual(format_relative_reset("raw-string", now=now), "raw-string")
        self.assertEqual(format_relative_reset("2026-11-24T19:20:00Z", now=now), "soon")
        self.assertEqual(format_relative_reset("2026-11-24T19:15:00Z", now=now), "soon")
        self.assertEqual(format_relative_reset("2026-11-24T19:20:30Z", now=now), "in <1m")
        self.assertEqual(format_relative_reset("2026-11-24T20:05:00Z", now=now), "in 45m")
        self.assertEqual(format_relative_reset("2026-11-24T23:56:00Z", now=now), "in 4h 36m")
        self.assertEqual(format_relative_reset("2026-11-25T00:20:00Z", now=now), "in 5h")

    def test_format_status_html_sections_and_clean_labels(self) -> None:
        idle_html = format_status_html(
            label="General",
            uptime="2h 5m",
            cpu_pct=12.0,
            load_str="0.10, 0.20, 0.30",
            mem_used_gib=4.0,
            mem_total_gib=16.0,
            mem_pct=25.0,
            busy_seconds=None,
            queue_depth=0,
            active_topics=0,
            model_label="Orchestrator: Neon High + Hydrogen High",
            workspace="/home/agy/workspaces/general",
            conv_id=None,
        )
        self.assertIn("📊 Status — General", idle_html)
        self.assertIn("🖥 System", idle_html)
        self.assertIn("💬 Topic", idle_html)
        self.assertIn("🟢 Idle", idle_html)
        self.assertIn("<i>none yet</i>", idle_html)
        self.assertNotIn("Storage:", idle_html)

        busy_html = format_status_html(
            label="Coding",
            uptime="1d 2h 5m",
            cpu_pct=50.0,
            load_str="1.0, 1.0, 1.0",
            mem_used_gib=8.0,
            mem_total_gib=16.0,
            mem_pct=50.0,
            busy_seconds=18,
            queue_depth=2,
            active_topics=1,
            model_label="Claude Opus 5.5 (High)",
            workspace="/home/agy/workspaces/topic_42",
            conv_id="conv-123",
        )
        self.assertIn("🟡 Busy (18s)", busy_html)
        self.assertIn("<code>conv-123</code>", busy_html)

        storage_html = format_status_html(
            label="General",
            uptime="2h 5m",
            cpu_pct=10.0,
            load_str="0.10, 0.20, 0.30",
            mem_used_gib=1.0,
            mem_total_gib=8.0,
            mem_pct=12.5,
            disks=[
                DiskUsage("/", 10 * 1024**3, 40 * 1024**3, 30 * 1024**3, 25.0),
                DiskUsage("/boot", 256 * 1024**2, 512 * 1024**2, 256 * 1024**2, 50.0),
                DiskUsage("/mnt/a&b", 1536 * 1024**3, 2 * 1024**4, 512 * 1024**3, 75.0),
            ],
            busy_seconds=None,
            queue_depth=0,
            active_topics=0,
            model_label="Orchestrator: Neon High + Hydrogen High",
            workspace="/home/agy/workspaces/general",
            conv_id=None,
        )
        system_section = storage_html.split("<b>💬 Topic</b>")[0]
        self.assertIn("  • <b>Storage:</b>", system_section)
        self.assertIn("<code>/</code>: <code>▓▓░░░░░░</code> 10.0/40.0 GiB (25%)", system_section)
        self.assertIn("<code>/boot</code>: <code>▓▓▓▓░░░░</code> 256.0/512.0 MiB (50%)", system_section)
        self.assertIn("<code>/mnt/a&amp;b</code>: <code>▓▓▓▓▓▓░░</code> 1.5/2.0 TiB (75%)", system_section)

    def test_format_usage_html(self) -> None:
        now = datetime(2026, 11, 24, 19, 20, 22, tzinfo=timezone.utc)
        usage = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "five_hour_pct": 15.0,
                    "five_hour_reset": "2026-11-24T23:56:22Z",
                    "weekly_pct": 92.0,
                    "weekly_reset": "2026-11-24T20:48:41Z",
                },
                {
                    "name": "Claude and GPT models",
                    "five_hour_pct": 100.0,
                    "five_hour_reset": "2026-11-25T00:19:55Z",
                    "weekly_pct": 100.0,
                    "weekly_reset": "2026-12-01T19:19:55Z",
                },
            ]
        }
        rendered = format_usage_html(usage, threshold=20.0, now=now)
        self.assertIn("📈 Model Quota Usage", rendered)
        self.assertIn("Gemini Models</b>\n", rendered)
        self.assertIn("  • <b>5h:</b> <b>15%</b> ⚠️\n    <code>▓▓░░░░░░░░</code>\n    resets in 4h 36m", rendered)
        self.assertIn("  • <b>Weekly:</b> <b>92%</b>\n    <code>▓▓▓▓▓▓▓▓▓░</code>\n    resets in 1h 28m", rendered)
        self.assertIn("Claude and GPT models</b>\n", rendered)
        self.assertIn("    resets Dec 01 19:19 UTC", rendered)
        self.assertEqual(format_weekly_reset(None, now=now), "—")
        self.assertEqual(format_weekly_reset("bad", now=now), "bad")

    def test_format_usage_html_warning_placement_and_100pct_reset_suppression(self) -> None:
        now = datetime(2026, 12, 1, 7, 32, 1, tzinfo=timezone.utc)
        usage = {
            "groups": [
                {
                    "name": "Claude and GPT models",
                    "five_hour_pct": 100.0,
                    "five_hour_reset": "1970-01-01T00:00:00Z",
                    "weekly_pct": 18.0,
                    "weekly_reset": "2026-12-01T21:07:12Z",
                },
                {
                    "name": "Zero With Past Reset",
                    "five_hour_pct": 0.0,
                    "five_hour_reset": "2026-12-01T07:30:00Z",
                    "weekly_pct": 100.0,
                    "weekly_reset": "2026-12-01T07:32:01Z",
                },
                {
                    "name": "Full With Future Reset",
                    "five_hour_pct": 100.0,
                    "five_hour_reset": "2026-12-01T10:32:01Z",
                },
                {
                    "name": "Full Missing Reset",
                    "five_hour_pct": 100.0,
                    "five_hour_reset": None,
                    "weekly_pct": 98.0,
                    "weekly_reset": "2026-12-05T12:00:00Z",
                },
            ]
        }
        rendered = format_usage_html(usage, threshold=20.0, now=now)
        self.assertIn(
            "<b>Claude and GPT models</b>\n"
            "  • <b>5h:</b> <b>100%</b>\n"
            "    <code>▓▓▓▓▓▓▓▓▓▓</code>\n"
            "  • <b>Weekly:</b> <b>18%</b> ⚠️\n"
            "    <code>▓▓░░░░░░░░</code>\n"
            "    resets in 13h 35m",
            rendered,
        )
        self.assertIn(
            "<b>Zero With Past Reset</b>\n"
            "  • <b>5h:</b> <b>0%</b> ⚠️\n"
            "    <code>░░░░░░░░░░</code>\n"
            "    resets soon\n"
            "  • <b>Weekly:</b> <b>100%</b>\n"
            "    <code>▓▓▓▓▓▓▓▓▓▓</code>",
            rendered,
        )
        self.assertFalse(
            rendered.split("<b>Zero With Past Reset</b>")[1].split("<b>Full With Future Reset</b>")[0].rstrip().endswith("resets soon")
        )
        self.assertIn(
            "<b>Full With Future Reset</b>\n"
            "  • <b>5h:</b> <b>100%</b>\n"
            "    <code>▓▓▓▓▓▓▓▓▓▓</code>\n"
            "    resets in 3h",
            rendered,
        )
        self.assertIn(
            "<b>Full Missing Reset</b>\n"
            "  • <b>5h:</b> <b>100%</b>\n"
            "    <code>▓▓▓▓▓▓▓▓▓▓</code>\n"
            "  • <b>Weekly:</b> <b>98%</b>\n"
            "    <code>▓▓▓▓▓▓▓▓▓▓</code>\n"
            "    resets Dec 05 12:00 UTC",
            rendered,
        )
        self.assertNotIn("resets —", rendered)

    def test_select_default_model_from_usage_thresholds(self) -> None:
        cfg = self._cfg(threshold=20.0)
        healthy = {"groups": [{"name": "Gemini Models", "five_hour_pct": 25.0, "weekly_pct": 90.0}]}
        spec, reason = select_default_model_from_usage(cfg, healthy)
        self.assertEqual(spec["preset"], "orchestrator-neon-medium-helium-medium")
        self.assertIsNone(reason)

        low_5h = {"groups": [{"name": "Gemini Models", "five_hour_pct": 19.0, "weekly_pct": 90.0}]}
        spec, reason = select_default_model_from_usage(cfg, low_5h)
        self.assertEqual(spec["preset"], "orchestrator-opus-high-sonnet-medium")
        self.assertIn("5h 19%", reason or "")

        low_wk = {"groups": [{"name": "Gemini Models", "five_hour_pct": 80.0, "weekly_pct": 10.0}]}
        spec, reason = select_default_model_from_usage(cfg, low_wk)
        self.assertEqual(spec["preset"], "orchestrator-opus-high-sonnet-medium")
        self.assertIn("weekly 10%", reason or "")

        cfg_30 = self._cfg(threshold=30.0)
        spec, reason = select_default_model_from_usage(cfg_30, healthy)
        self.assertEqual(spec["preset"], "orchestrator-opus-high-sonnet-medium")

    def test_resolve_model_label(self) -> None:
        models = [
            ("gemini-4-neon-high", "Gemini 4 Neon (High)"),
            ("gemini-4-neon-low", "Gemini 4 Neon (Low)"),
            ("claude-opus-5-5-high", "Claude Opus 5.5 (High)"),
        ]
        self.assertEqual(resolve_model_label("claude-opus-5-5-high", models), ("claude-opus-5-5-high", "Claude Opus 5.5 (High)"))
        self.assertEqual(resolve_model_label("Gemini 4 Neon (High)", models), ("gemini-4-neon-high", "Gemini 4 Neon (High)"))
        self.assertEqual(resolve_model_label("opus 5.5 high", models), ("claude-opus-5-5-high", "Claude Opus 5.5 (High)"))
        # Ambiguous substring returns None
        self.assertIsNone(resolve_model_label("gemini-4-neon", models))

    def test_find_depleted_quota(self) -> None:
        healthy = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "description": "Gemini 4 Neon",
                    "five_hour_pct": 84.0,
                    "five_hour_reset": "2026-11-27T22:22:59Z",
                    "weekly_pct": 41.0,
                    "weekly_reset": "2026-12-03T07:34:04Z",
                }
            ]
        }
        self.assertIsNone(find_depleted_quota(healthy, {"quota_group": "Gemini Models"}))

        five_h_zero = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "description": "Orchestrator (Neon)",
                    "five_hour_pct": 0.0,
                    "five_hour_reset": "2026-11-27T22:22:59Z",
                    "weekly_pct": 45.0,
                    "weekly_reset": "2026-12-03T07:34:04Z",
                }
            ]
        }
        res_5h = find_depleted_quota(five_h_zero, {"quota_group": "Gemini Models"})
        self.assertIsNotNone(res_5h)
        assert res_5h is not None
        self.assertEqual(res_5h["buckets"], ["5h"])
        self.assertEqual(res_5h["reset_iso"], "2026-11-27T22:22:59Z")

        both_zero = {
            "groups": [
                {
                    "name": "Claude and GPT models",
                    "description": "Claude Opus 5.5",
                    "five_hour_pct": 0.0,
                    "five_hour_reset": "1970-01-01T00:00:00Z",
                    "weekly_pct": 0.0,
                    "weekly_reset": "2026-12-01T21:07:12Z",
                }
            ]
        }
        # Inference from model slug when quota_group omitted, ignoring 1970 placeholder
        res_infer = find_depleted_quota(
            both_zero, {"model": "claude-opus-5-5-high", "label": "Claude Opus 5.5"}
        )
        self.assertIsNotNone(res_infer)
        assert res_infer is not None
        self.assertEqual(res_infer["group"], "Claude and GPT models")
        self.assertEqual(res_infer["buckets"], ["5h", "weekly"])
        self.assertEqual(res_infer["reset_iso"], "2026-12-01T21:07:12Z")

        epoch_only = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "five_hour_pct": 0.0,
                    "five_hour_reset": "1970-01-01T00:00:00Z",
                    "weekly_pct": 50.0,
                }
            ]
        }
        res_epoch = find_depleted_quota(epoch_only, {"quota_group": "Gemini Models"})
        self.assertIsNotNone(res_epoch)
        assert res_epoch is not None
        self.assertIsNone(res_epoch["reset_ts"])

    def test_format_usage_html_and_quota_helpers_handle_disabled_buckets(self) -> None:
        now = datetime(2026, 12, 1, 14, 23, 0, tzinfo=timezone.utc)
        usage = {
            "groups": [
                {
                    "name": "Gemini Models",
                    "five_hour_pct": 0.0,
                    "five_hour_disabled": True,
                    "five_hour_reset": None,
                    "weekly_pct": 76.0,
                    "weekly_disabled": False,
                    "weekly_reset": "2026-12-08T06:24:37Z",
                },
                {
                    "name": "Claude and GPT models",
                    "five_hour_pct": 100.0,
                    "five_hour_disabled": True,
                    "five_hour_reset": None,
                    "weekly_pct": 0.0,
                    "weekly_disabled": False,
                    "weekly_reset": "2026-12-01T21:07:12Z",
                },
                {
                    "name": "Weekly Disabled Group",
                    "five_hour_pct": 85.0,
                    "five_hour_disabled": False,
                    "five_hour_reset": "2026-12-01T18:23:00Z",
                    "weekly_pct": 0.0,
                    "weekly_disabled": True,
                    "weekly_reset": None,
                },
            ]
        }
        rendered = format_usage_html(usage, threshold=20.0, now=now)
        self.assertIn(
            "<b>Gemini Models</b>\n"
            "  • <b>5h:</b> <i>disabled</i>\n"
            "  • <b>Weekly:</b> <b>76%</b>\n"
            "    <code>▓▓▓▓▓▓▓▓░░</code>\n"
            "    resets Dec 08 06:24 UTC",
            rendered,
        )
        self.assertIn(
            "<b>Claude and GPT models</b>\n"
            "  • <b>5h:</b> <i>disabled</i>\n"
            "  • <b>Weekly:</b> <b>0%</b> ⚠️\n"
            "    <code>░░░░░░░░░░</code>\n"
            "    resets in 6h 44m",
            rendered,
        )
        self.assertIn(
            "<b>Weekly Disabled Group</b>\n"
            "  • <b>5h:</b> <b>85%</b>\n"
            "    <code>▓▓▓▓▓▓▓▓░░</code>\n"
            "    resets in 4h\n"
            "  • <b>Weekly:</b> <i>disabled</i>",
            rendered,
        )
        self.assertNotIn("resets —", rendered)

        cfg = self._cfg(threshold=20.0)
        spec, reason = select_default_model_from_usage(cfg, usage)
        self.assertEqual(spec["preset"], "orchestrator-neon-medium-helium-medium")
        self.assertIsNone(reason)

        self.assertIsNone(find_depleted_quota(usage, {"quota_group": "Gemini Models"}))
        res_3p = find_depleted_quota(usage, {"quota_group": "Claude and GPT models"})
        self.assertIsNotNone(res_3p)
        assert res_3p is not None
        self.assertEqual(res_3p["buckets"], ["weekly"])
        self.assertIsNone(find_depleted_quota(usage, {"quota_group": "Weekly Disabled Group"}))

    def test_reboot_notice_and_watchdog_bootstatus(self) -> None:
        self.assertEqual(describe_watchdog_bootstatus(0), "normal / non-watchdog reset")
        self.assertEqual(describe_watchdog_bootstatus(0x20), "watchdog reset")
        self.assertEqual(describe_watchdog_bootstatus(0x21), "watchdog reset, overheat")
        self.assertEqual(describe_watchdog_bootstatus(0xA0), "watchdog reset, flags 0x80")

        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            boot_p = root / "boot_id"
            wdt_p = root / "bootstatus"
            self.assertIsNone(read_boot_id(boot_p))
            self.assertIsNone(read_watchdog_bootstatus(wdt_p))
            boot_p.write_text("  390e70a7-f2b7-415e-9f2c-48fc5503eb2c \n", encoding="utf-8")
            wdt_p.write_text("32\n", encoding="utf-8")
            self.assertEqual(read_boot_id(boot_p), "390e70a7-f2b7-415e-9f2c-48fc5503eb2c")
            self.assertEqual(read_watchdog_bootstatus(wdt_p), 32)
            wdt_p.write_text("0x20\n", encoding="utf-8")
            self.assertEqual(read_watchdog_bootstatus(wdt_p), 0x20)
            wdt_p.write_text("not-an-int", encoding="utf-8")
            self.assertIsNone(read_watchdog_bootstatus(wdt_p))

        normal_html = format_reboot_notice_html(
            hostname="gummy",
            uptime="1m",
            boot_id="390e70a7-f2b7-415e-9f2c-48fc5503eb2c",
            bootstatus=0,
        )
        self.assertIn("🔄 Host rebooted", normal_html)
        self.assertIn("<code>0</code> (normal / non-watchdog reset)", normal_html)
        self.assertIn("<code>390e70a7</code>", normal_html)

        wdt_html = format_reboot_notice_html(
            hostname="gummy<test>",
            uptime="0m",
            boot_id="aaaaaaaa-1111-2222-3333-444444444444",
            bootstatus=0x20,
        )
        self.assertIn("⚠️ Host rebooted — watchdog reset", wdt_html)
        self.assertIn("<code>gummy&lt;test&gt;</code>", wdt_html)
        self.assertIn("<code>0x20</code> (watchdog reset)", wdt_html)

        no_wdt_html = format_reboot_notice_html(
            hostname="gummy",
            uptime="2m",
            boot_id="bbbbbbbb-1111-2222-3333-444444444444",
            bootstatus=None,
        )
        self.assertIn("🔄 Host rebooted", no_wdt_html)
        self.assertNotIn("Watchdog bootstatus", no_wdt_html)

    def test_inline_runtime_error_detection_and_turn_error_formatting(self) -> None:
        self.assertTrue(
            is_stale_model_error_text(
                "⚠ failed to construct executor: unknown model key MODEL_PLACEHOLDER_M537: model not found"
            )
        )
        self.assertTrue(is_stale_model_error_text("Unknown model ID: gemini-4-neon-high"))
        self.assertFalse(is_stale_model_error_text("Normal response discussing models"))

        for sample in (
            "⚠ agent executor error: generating and executing: unknown model key MODEL_PLACEHOLDER_M537: model not found",
            "⚠ failed to construct executor: unknown model key MODEL_PLACEHOLDER_M537: model not found",
            "⚠ NOT_FOUND (code 404): Requested entity was not found.",
        ):
            self.assertEqual(extract_inline_runtime_error(sample), sample)

        # Normal replies, multi-line/long text, or after mid-turn output must not match.
        self.assertIsNone(extract_inline_runtime_error("⚠️ Note: please verify your config before continuing."))
        self.assertIsNone(extract_inline_runtime_error("⚠ failed to construct executor: " + "x" * 500))
        self.assertIsNone(
            extract_inline_runtime_error(
                "⚠ failed to construct executor: model not found",
                delivered_mid_turn_count=1,
            )
        )

        stale_msg = format_turn_error_markdown(
            "ERROR",
            "⚠ failed to construct executor: unknown model key MODEL_PLACEHOLDER_M537: model not found",
        )
        self.assertTrue(stale_msg.startswith("❌ agy failed (ERROR):\nfailed to construct executor:"))
        self.assertIn("/model", stale_msg)
        self.assertIn("/restart", stale_msg)

        acp_msg = format_turn_error_markdown("ERROR", "ACP session/prompt timed out after 30s")
        self.assertIn("run /restart", acp_msg)

        tr_msg = format_turn_error_markdown("ERROR", "⚠ NOT_FOUND (code 404): Requested entity was not found.")
        self.assertIn("transient backend error", tr_msg)
        self.assertIn("/restart", tr_msg)

    def test_format_duration_str_and_read_git_rev(self) -> None:
        self.assertEqual(format_duration_str(-5), "0s")
        self.assertEqual(format_duration_str(42), "42s")
        self.assertEqual(format_duration_str(125), "2m")
        self.assertEqual(format_duration_str(7200), "2h")
        self.assertEqual(format_duration_str(7320), "2h 2m")
        self.assertEqual(format_duration_str(90061), "1d 1h 1m")

        with tempfile.TemporaryDirectory() as td:
            repo = Path(td)
            self.assertIsNone(read_git_rev(repo))

            git_dir = repo / ".git"
            (git_dir / "refs" / "heads").mkdir(parents=True)
            (git_dir / "HEAD").write_text("ref: refs/heads/main\n", encoding="utf-8")
            (git_dir / "refs" / "heads" / "main").write_text(
                "ABCDEF1234567890abcdef1234567890abcdef12\n", encoding="utf-8"
            )
            self.assertEqual(read_git_rev(repo), "abcdef1")

            # packed-refs fallback when loose ref absent
            (git_dir / "refs" / "heads" / "main").unlink()
            (git_dir / "packed-refs").write_text(
                "# pack-refs\n1234567890abcdef1234567890abcdef12345678 refs/heads/main\n",
                encoding="utf-8",
            )
            self.assertEqual(read_git_rev(repo), "1234567")

            # Detached HEAD
            (git_dir / "HEAD").write_text(
                "9876543210fedcba9876543210fedcba98765432\n", encoding="utf-8"
            )
            self.assertEqual(read_git_rev(repo), "9876543")

    def test_format_status_html_bridge_agy_and_quota_hold(self) -> None:
        base_kwargs = {
            "label": "General",
            "uptime": "1d 2h 3m",
            "cpu_pct": 10.0,
            "load_str": "0.10, 0.20, 0.30",
            "mem_used_gib": 2.0,
            "mem_total_gib": 8.0,
            "mem_pct": 25.0,
            "busy_seconds": None,
            "queue_depth": 0,
            "active_topics": 1,
            "model_label": "Orchestrator: Neon Medium + Hydrogen Medium",
            "workspace": "/home/agy/workspaces/general",
            "conv_id": "conv-abc",
        }
        healthy = format_status_html(
            **base_kwargs,
            bridge_uptime="3h 15m",
            bridge_pid=4242,
            bridge_rev="1ae27f5",
            agy_cli_version="1.5.31",
            acp_status=AcpStatusInfo(
                enabled=True,
                running=True,
                version="1.5.31",
                uptime_seconds=11700.0,
                pid=4250,
                sessions=2,
            ),
            update_check_summary="every 4h (next in 2h 10m)",
            pending_restart_summary="pending when quiet (waiting on 1 active turn · notifying General)",
            quota_hold_summary="paused (auto-resume in 45m)",
        )
        self.assertIn("<b>🤖 Bridge &amp; agy</b>", healthy)
        self.assertIn(
            "<b>Bridge:</b> up 3h 15m · rev <code>1ae27f5</code> · PID <code>4242</code>",
            healthy,
        )
        self.assertIn("<b>agy CLI:</b> <code>1.5.31</code>", healthy)
        self.assertIn(
            "<b>agy ACP:</b> 🟢 <code>1.5.31</code> · up 3h 15m · 2 sessions · PID <code>4250</code>",
            healthy,
        )
        self.assertIn("<b>Updates:</b> every 4h (next in 2h 10m)", healthy)
        self.assertIn(
            "<b>Restart:</b> ⏳ pending when quiet (waiting on 1 active turn · notifying General)",
            healthy,
        )
        self.assertIn("<b>Quota hold:</b> ⏸️ paused (auto-resume in 45m)", healthy)

        stale = format_status_html(
            **base_kwargs,
            agy_cli_version="1.5.31",
            acp_status=AcpStatusInfo(
                enabled=True,
                running=True,
                version="1.5.30",
                uptime_seconds=60.0,
                pid=99,
                sessions=1,
                binary_updated=True,
            ),
        )
        self.assertIn("🟡 <code>1.5.30</code> (stale — recycles when idle) · up 1m · 1 session", stale)

        mismatch = format_status_html(
            **base_kwargs,
            agy_cli_version="1.5.31",
            acp_status=AcpStatusInfo(
                enabled=True, running=True, version="1.5.30", sessions=0
            ),
        )
        self.assertIn("🟡 <code>1.5.30</code> (version mismatch)", mismatch)

        idle_acp = format_status_html(
            **base_kwargs,
            agy_cli_version="1.5.31",
            acp_status=AcpStatusInfo(enabled=True, running=False),
        )
        self.assertIn("<b>agy ACP:</b> ⚪ idle / not started", idle_acp)

        cli_mode = format_status_html(
            **base_kwargs,
            agy_cli_version=None,
            acp_status=AcpStatusInfo(enabled=False, running=False),
        )
        self.assertIn("<b>agy CLI:</b> <i>unknown</i>", cli_mode)
        self.assertIn("<b>agy ACP:</b> <i>disabled (CLI mode)</i>", cli_mode)
        self.assertNotIn("<b>Restart:</b>", cli_mode)

    def test_format_cost_status_spend_and_usage_footer(self) -> None:
        self.assertEqual(format_usd(0.0), "$0.00")
        self.assertEqual(format_usd(0.0042), "$0.0042")
        self.assertEqual(format_usd(0.1234), "$0.123")
        self.assertEqual(format_usd(2.149, estimated=True), "~$2.15")
        self.assertEqual(format_tokens_short(950), "950")
        self.assertEqual(format_tokens_short(42_300), "42.3K")
        self.assertEqual(format_tokens_short(1_240_000), "1.24M")
        self.assertEqual(format_cost_model_name("gemini-4-neon"), "Gemini 4 Neon")
        self.assertEqual(format_cost_model_name("claude-opus-5-5+claude-sonnet-5-5"), "Claude Opus 5.5 + Claude Sonnet 5.5")

        empty_html = format_cost_html(
            title="Past 24h",
            summary={"turns": 0},
            topic_label="General",
        )
        self.assertIn("Estimated API Cost — Past 24h", empty_html)
        self.assertIn("No tracked turns in this window yet.", empty_html)
        self.assertNotIn("7d:", empty_html)

        full_html = format_cost_html(
            title="Past 24h",
            subtitle="Gemini Models: Dec 27 06:14 – Jan 03 06:14 UTC (resets in 2d 0h 0m)",
            summary={
                "turns": 3,
                "total_tokens": 1_500_000,
                "total_usd": 0.42,
                "input_usd": 0.12,
                "cache_read_usd": 0.05,
                "output_usd": 0.25,
                "thinking_usd": 0.10,
                "min_usd": 0.42,
                "max_usd": 0.42,
                "any_estimated": False,
                "by_topic": [{"thread_id": 1, "label": "General", "turns": 3, "total_usd": 0.42, "any_estimated": False}],
                "by_model": [
                    {"model": "gemini-4-neon", "turns": 2, "total_tokens": 500_000, "total_usd": 0.22, "min_usd": 0.22, "max_usd": 0.22, "any_estimated": False},
                    {"model": "gemini-4-hydrogen", "turns": 3, "total_tokens": 1_000_000, "total_usd": 0.20, "min_usd": 0.20, "max_usd": 0.20, "any_estimated": False},
                ],
            },
            topic_label="General",
            session_summary={"turns": 2, "total_tokens": 900_000, "total_usd": 0.30, "any_estimated": False},
            last_turn={
                "total_usd": 0.072,
                "total_tokens": 250_000,
                "duration_s": 145.0,
                "estimated": False,
                "by_model": [
                    {"model": "gemini-4-neon", "total_usd": 0.036},
                    {"model": "gemini-4-hydrogen", "total_usd": 0.036},
                ],
            },
        )
        self.assertIn("Estimated API Cost — Past 24h", full_html)
        self.assertIn(
            "<i>Gemini Models: Dec 27 06:14 – Jan 03 06:14 UTC (resets in 2d 0h 0m)</i>",
            full_html,
        )
        self.assertIn("Views: /cost cycle · /cost 24h · /cost 7d · /cost 30d · /cost topic · /cost all", full_html)
        self.assertNotIn("Past 7d:", full_html)
        self.assertIn("\n  • <b>Session:</b> $0.300 (2 turns · 900K tok)\n  • <b>Last turn:</b> $0.072 (2m 25s · 250K tok — Gemini 4 Neon $0.036 + Gemini 4 Hydrogen $0.036)", full_html)

        est_html = format_cost_html(
            title="Past 7d",
            summary={
                "turns": 1,
                "total_tokens": 100_000,
                "total_usd": 0.36,
                "input_usd": 0.15,
                "cache_read_usd": 0.015,
                "output_usd": 0.195,
                "thinking_usd": 0.0,
                "min_usd": 0.24,
                "max_usd": 0.48,
                "any_estimated": True,
                "by_topic": [],
                "by_model": [
                    {"model": "gemini-4-neon+gemini-4-hydrogen", "turns": 1, "total_tokens": 100_000, "total_usd": 0.36, "min_usd": 0.24, "max_usd": 0.48, "any_estimated": True},
                ],
            },
            topic_label="General",
            show_by_topic=False,
        )
        self.assertIn("~$0.360 (1 turn · 100K tok) (range $0.240–$0.480)", est_html)
        self.assertIn("range $0.240–$0.480", est_html)

        status_html = format_status_html(
            label="General",
            uptime="1h",
            cpu_pct=5.0,
            load_str="0.1, 0.1, 0.1",
            mem_used_gib=1.0,
            mem_total_gib=8.0,
            mem_pct=12.5,
            busy_seconds=None,
            queue_depth=0,
            active_topics=0,
            model_label="Test",
            workspace="/ws",
            conv_id="cid-1",
            spend_summary="session $0.300 (2 turns) · last $0.072",
        )
        self.assertIn("• <b>Spend:</b> session $0.300 (2 turns) · last $0.072", status_html)

        usage_html = format_usage_html(
            {"groups": [{"name": "Gemini Models", "five_hour_pct": 80.0, "weekly_pct": 70.0}]},
            threshold=20.0,
            spend_footer="<b>Bridge spend:</b> 24h $0.420 · 7d $1.20 (<code>/cost</code> for details)",
        )
        self.assertIn("\n\n💰 <b>Bridge spend:</b> 24h $0.420 · 7d $1.20", usage_html)

    def test_format_turn_interval_and_cost_last_turn_interval(self) -> None:
        tz = timezone.utc
        ref = datetime(2026, 12, 20, 19, 25, 0, tzinfo=tz)
        # Same day
        same_end = datetime(2026, 12, 20, 18, 16, 33, tzinfo=tz).timestamp()
        self.assertEqual(format_turn_interval(same_end, 16.0, now=ref), "18:16:17–18:16:33")
        # Previous day
        prev_end = datetime(2026, 12, 19, 14, 10, 45, tzinfo=tz).timestamp()
        self.assertEqual(format_turn_interval(prev_end, 30.0, now=ref), "Dec 19 14:10:15–14:10:45")
        # Crossed midnight
        cross_end = datetime(2026, 12, 20, 0, 1, 20, tzinfo=tz).timestamp()
        self.assertEqual(format_turn_interval(cross_end, 130.0, now=ref), "Dec 19 23:59:10–Dec 20 00:01:20")
        # duration_s=None fallback and finished_at=None
        self.assertEqual(format_turn_interval(same_end, None, now=ref), "18:16:33")
        self.assertEqual(format_turn_interval(prev_end, None, now=ref), "Dec 19 14:10:45")
        self.assertIsNone(format_turn_interval(None, 10.0, now=ref))

        rendered = format_cost_html(
            title="Past 24h",
            summary={"turns": 0},
            topic_label="General",
            last_turn={
                "total_usd": 0.072,
                "total_tokens": 250_000,
                "duration_s": 16.0,
                "finished_at": same_end,
                "estimated": False,
                "by_model": [
                    {"model": "gemini-4-neon", "total_usd": 0.036},
                    {"model": "gemini-4-hydrogen", "total_usd": 0.036},
                ],
            },
            now=ref,
        )
        self.assertIn(
            "• <b>Last turn:</b> $0.072 (18:16:17–18:16:33 · 16s · 250K tok — Gemini 4 Neon $0.036 + Gemini 4 Hydrogen $0.036)",
            rendered,
        )
        multi_min_end = datetime(2026, 12, 20, 19, 25, 27, tzinfo=tz).timestamp()
        multi_min_html = format_cost_html(
            title="Past 24h",
            summary={"turns": 0},
            topic_label="General",
            last_turn={
                "total_usd": 0.958,
                "total_tokens": 3_480_000,
                "duration_s": 162.0,
                "finished_at": multi_min_end,
                "estimated": False,
                "by_model": [
                    {"model": "gemini-4-neon", "total_usd": 0.191},
                    {"model": "gemini-4-hydrogen", "total_usd": 0.768},
                ],
            },
            now=ref,
        )
        self.assertIn(
            "• <b>Last turn:</b> $0.958 (19:22:45–19:25:27 · 2m 42s · 3.48M tok — Gemini 4 Neon $0.191 + Gemini 4 Hydrogen $0.768)",
            multi_min_html,
        )

    def test_format_pending_reactions_context(self) -> None:
        self.assertEqual(format_pending_reactions_context([]), "")
        rendered = format_pending_reactions_context(
            [
                {"message_id": 10, "emoji": "👍", "action": "added", "sender": "bot", "preview": "Done"},
                {"message_id": 10, "emoji": "🔥", "action": "added", "sender": "bot", "preview": "Done"},
                {"message_id": 11, "emoji": "😂", "action": "removed", "sender": "bot (bridge)", "preview": "Status"},
                {"message_id": 12, "emoji": "👍", "action": "removed", "sender": "user", "preview": "Note"},
                {"message_id": 12, "emoji": "❤", "action": "added", "sender": "user", "preview": "Note"},
                {"message_id": 13, "emoji": "🎉", "action": "added", "sender": None, "preview": None},
                {"message_id": 14, "emoji": "😢", "action": "removed", "sender": None, "preview": None},
                {"message_id": 15, "emoji": "👎", "action": "removed", "sender": None, "preview": None},
                {"message_id": 15, "emoji": "👍", "action": "added", "sender": None, "preview": None},
            ]
        )
        self.assertEqual(
            rendered.splitlines(),
            [
                '[User reacted with 👍 🔥 to bot message (#10): "Done"]',
                '[User removed 😂 reaction from bot (bridge) message (#11): "Status"]',
                '[User changed reaction on user message (#12) (removed 👍, added ❤): "Note"]',
                "[User reacted with 🎉 to unrecorded message #13 (message content not in bridge log — do not assume which message it was)]",
                "[User removed 😢 reaction from unrecorded message #14 (message content not in bridge log — do not assume which message it was)]",
                "[User changed reaction on unrecorded message #15 (removed 👎, added 👍; message content not in bridge log — do not assume which message it was)]",
            ],
        )

    def test_format_turn_cost_html(self) -> None:
        tz = timezone.utc
        ref = datetime(2026, 12, 22, 10, 0, 0, tzinfo=tz)
        fin_ts = datetime(2026, 12, 22, 9, 15, 1, tzinfo=tz).timestamp()

        exact_html = format_turn_cost_html(
            turn={
                "kind": "prompt",
                "status": "SUCCESS",
                "duration_s": 145.0,
                "finished_at": fin_ts,
                "total_tokens": 350_000,
                "input_tokens": 50_000,
                "cache_read_tokens": 290_000,
                "output_tokens": 10_000,
                "thinking_tokens": 2_500,
                "input_usd": 0.15,
                "cache_read_usd": 0.04,
                "output_usd": 0.15,
                "thinking_usd": 0.0375,
                "total_usd": 0.34,
                "estimated": False,
                "by_model": [
                    {"model": "gemini-4-neon", "steps": 1, "total": 100_000, "total_usd": 0.19},
                    {"model": "gemini-helium", "steps": 3, "total": 250_000, "total_usd": 0.15},
                ],
            },
            topic_label="General",
            message_ref={"message_id": 42, "sender": "user", "preview": "Run tests & check <logs>"},
            match_source="exact",
            now=ref,
        )
        self.assertIn("<b>💰 Turn Cost — General</b>", exact_html)
        self.assertIn('<i>Re: #42 (you): &quot;Run tests &amp; check &lt;logs&gt;&quot;</i>', exact_html)
        self.assertIn("<b>Total:</b> $0.340 (350K tok)", exact_html)
        self.assertIn("• <b>Breakdown:</b> $0.150 in · $0.040 cache · $0.150 out ($0.037 think)", exact_html)
        self.assertIn("• <b>Tokens:</b> 50.0K in · 290K cache · 10.0K out (2.5K think)", exact_html)
        self.assertIn("• <b>When:</b> 09:12:36–09:15:01 (2m 25s)", exact_html)
        self.assertIn("• <b>Turn:</b> prompt · SUCCESS", exact_html)
        self.assertIn("• <b>Gemini 4 Neon:</b> $0.190 (100K tok · 1 step)", exact_html)
        self.assertIn("• <b>Gemini Helium:</b> $0.150 (250K tok · 3 steps)", exact_html)
        self.assertNotIn("Matched by timestamp", exact_html)

        ts_html = format_turn_cost_html(
            turn={
                "kind": "compact",
                "status": "ERROR",
                "duration_s": None,
                "finished_at": None,
                "total_tokens": None,
                "total_usd": 0.25,
                "min_usd": 0.18,
                "max_usd": 0.32,
                "estimated": True,
                "pricing_model": "gemini-4-neon",
                "by_model": [],
            },
            topic_label="News",
            message_ref={"message_id": 99, "sender": "bot", "preview": ""},
            match_source="timestamp",
            now=ref,
        )
        self.assertIn("<i>Re: #99 (bot)</i>", ts_html)
        self.assertIn("<b>Total:</b> ~$0.250 (range $0.180–$0.320)", ts_html)
        self.assertIn("• <b>Turn:</b> compact · ERROR · Gemini 4 Neon", ts_html)
        self.assertIn("<i>Matched by timestamp (recorded before exact message linking)</i>", ts_html)

    def test_weekly_quota_cycle_helpers_and_subtitle(self) -> None:
        # Matches primary group case-insensitively
        extracted = extract_weekly_reset_from_usage(
            {
                "groups": [
                    {
                        "name": "Claude and GPT models",
                        "weekly_reset": "2027-01-05T10:00:00Z",
                    },
                    {
                        "name": "gemini models",
                        "weekly_reset": "2027-01-03T06:14:02Z",
                    },
                ]
            },
            "Gemini Models",
        )
        assert extracted is not None
        self.assertEqual(extracted[0], "gemini models")
        self.assertEqual(extracted[2], "2027-01-03T06:14:02Z")

        # Does NOT fall back to another group when primary exists with weekly_reset=None
        self.assertIsNone(
            extract_weekly_reset_from_usage(
                {
                    "groups": [
                        {
                            "name": "Gemini Models",
                            "weekly_reset": None,
                        },
                        {
                            "name": "Claude and GPT models",
                            "weekly_reset": "2027-01-05T10:00:00Z",
                        },
                    ]
                },
                "Gemini Models",
            )
        )

        # Disabled primary bucket returns None even if reset_time present
        self.assertIsNone(
            extract_weekly_reset_from_usage(
                {
                    "groups": [
                        {
                            "name": "Gemini Models",
                            "weekly_disabled": True,
                            "weekly_reset": "2027-01-03T06:14:02Z",
                        },
                        {
                            "name": "Claude and GPT models",
                            "weekly_reset": "2027-01-05T10:00:00Z",
                        },
                    ]
                },
                "Gemini Models",
            )
        )

        # Epoch / invalid timestamps ignored; fallback only when primary absent
        self.assertIsNone(
            extract_weekly_reset_from_usage(
                {
                    "groups": [
                        {"name": "Other", "weekly_reset": "1970-01-01T00:00:00Z"},
                        {"name": "Other2", "weekly_reset": "bad-date"},
                    ]
                },
                "Gemini Models",
            )
        )
        fallback = extract_weekly_reset_from_usage(
            {
                "groups": [
                    {
                        "name": "Claude and GPT models",
                        "weekly_reset": "2027-01-05T10:00:00Z",
                    }
                ]
            },
            "Gemini Models",
        )
        assert fallback is not None
        self.assertEqual(fallback[0], "Claude and GPT models")

        reset_dt = datetime(2027, 1, 3, 6, 14, 2, tzinfo=timezone.utc)
        cycle = build_weekly_quota_cycle(
            "Gemini Models", reset_dt.timestamp(), "2027-01-03T06:14:02Z"
        )
        self.assertEqual(cycle.start_ts, reset_dt.timestamp() - WEEKLY_QUOTA_INTERVAL_SECONDS)
        self.assertFalse(cycle.projected)

        # Project at exact boundary, mid-week, and multi-week gap
        p0 = project_weekly_quota_cycle(
            "Gemini Models", reset_dt.timestamp(), now_ts=reset_dt.timestamp()
        )
        self.assertTrue(p0.projected)
        self.assertEqual(p0.start_ts, reset_dt.timestamp())
        self.assertEqual(p0.reset_ts, reset_dt.timestamp() + WEEKLY_QUOTA_INTERVAL_SECONDS)

        p_mid = project_weekly_quota_cycle(
            "Gemini Models", reset_dt.timestamp(), now_ts=reset_dt.timestamp() + 3600
        )
        self.assertEqual(p_mid.start_ts, reset_dt.timestamp())

        p_gap = project_weekly_quota_cycle(
            "Gemini Models",
            reset_dt.timestamp(),
            now_ts=reset_dt.timestamp() + WEEKLY_QUOTA_INTERVAL_SECONDS + 120,
            stale_fallback=True,
        )
        self.assertEqual(p_gap.start_ts, reset_dt.timestamp() + WEEKLY_QUOTA_INTERVAL_SECONDS)
        self.assertTrue(p_gap.stale_fallback)
        self.assertLess(p_gap.start_ts, reset_dt.timestamp() + WEEKLY_QUOTA_INTERVAL_SECONDS + 120)
        self.assertGreater(p_gap.reset_ts, reset_dt.timestamp() + WEEKLY_QUOTA_INTERVAL_SECONDS + 120)

        now_ref = datetime(2027, 1, 1, 6, 14, 2, tzinfo=timezone.utc)
        self.assertEqual(
            format_weekly_cycle_subtitle(cycle, now=now_ref),
            "Gemini Models: Dec 27 06:14 – Jan 03 06:14 UTC (resets in 2d 0h 0m)",
        )
        self.assertEqual(
            format_weekly_cycle_subtitle(cycle, now=reset_dt),
            "Gemini Models: Dec 27 06:14 – Jan 03 06:14 UTC (resets soon)",
        )
        self.assertEqual(
            format_weekly_cycle_subtitle(p0, now=reset_dt),
            "Gemini Models: Jan 03 06:14 – Jan 10 06:14 UTC (since last reset; new cycle not active yet)",
        )
        self.assertEqual(
            format_weekly_cycle_subtitle(p_gap, now=reset_dt),
            "Gemini Models: Jan 10 06:14 – Jan 17 06:14 UTC (estimated from cached reset; /usage unavailable)",
        )

    def test_format_status_context_grid_and_context_html(self) -> None:
        from agy_bridge.agy.context_usage import (
            ContextBreakdown,
            ContextStatusInfo,
            TrackedContextFile,
        )
        from agy_bridge.telegram.formatters import (
            format_context_html,
            render_context_grid,
        )

        # /status context line variations
        s_norm = format_status_html(
            label="General",
            uptime="1h",
            cpu_pct=5.0,
            load_str="0.1, 0.1, 0.1",
            mem_used_gib=1.0,
            mem_total_gib=8.0,
            mem_pct=12.5,
            busy_seconds=12,
            queue_depth=0,
            active_topics=1,
            model_label="Orchestrator (Neon)",
            workspace="/tmp/ws",
            conv_id="abcdef12-3456",
            context_status=ContextStatusInfo(used=107_285, size=1_048_576, turn_busy=True),
        )
        self.assertIn("<b>Context:</b> <code>▓░░░░░░░</code> 107K / 1.05M (10%) · live", s_norm)

        s_cp = format_status_html(
            label="General",
            uptime="1h",
            cpu_pct=5.0,
            load_str="0.1, 0.1, 0.1",
            mem_used_gib=1.0,
            mem_total_gib=8.0,
            mem_pct=12.5,
            busy_seconds=None,
            queue_depth=0,
            active_topics=0,
            model_label="Orchestrator (Neon)",
            workspace="/tmp/ws",
            conv_id="abcdef12-3456",
            context_status=ContextStatusInfo(
                used=None,
                size=1_048_576,
                size_estimated=True,
                just_compacted=True,
                checkpoint_tokens=4_200,
            ),
        )
        self.assertIn("<b>Context:</b> <code>░░░░░░░░</code> compacted · ~4.2K summary · ~1.05M limit", s_cp)

        many_arts = tuple(
            TrackedContextFile(f"art_{i}.png", f"/tmp/art_{i}.png", 4000, 1000, "artifact")
            for i in range(8)
        )
        bd = ContextBreakdown(
            conversation_id="abcdef12-3456-7890",
            model="gemini-pro-orchestrator-neon",
            used=120_000,
            size=1_048_576,
            size_estimated=False,
            auto_compact_ceiling=524_288,
            just_compacted=False,
            turn_busy=False,
            used_source="acp_live",
            free=928_576,
            system_and_tools_tokens=15_000,
            rules_tokens=4_300,
            checkpoint_buffer_tokens=4_200,
            user_messages_tokens=1_500,
            user_messages_count=2,
            agent_responses_tokens=15_000,
            agent_responses_count=12,
            tool_calls_tokens=79_000,
            tool_calls_count=30,
            system_messages_tokens=1_000,
            system_messages_count=1,
            has_transcript_breakdown=True,
            checkpoint_count=3,
            last_checkpoint_at="2027-01-02T07:47:24Z",
            last_checkpoint_summary_tokens=4_200,
            steps_since_checkpoint=45,
            rule_files=(TrackedContextFile("AGENTS.md", "/tmp/AGENTS.md", 17200, 4300, "rule"),),
            workspace_files=(TrackedContextFile("MEMORY.md", "/tmp/MEMORY.md", 8000, 2000, "memory"),),
            artifact_files=many_arts,
            skills_count=6,
            mcp_servers=("docs",),
        )
        grid = render_context_grid(bd)
        grid_lines = grid.splitlines()
        self.assertEqual(len(grid_lines), 4)
        self.assertTrue(all(len(line) == 25 for line in grid_lines))
        self.assertEqual(len(grid.replace("\n", "")), 100)
        self.assertLessEqual(set(grid.replace("\n", "")), set("#=+."))
        self.assertGreaterEqual(sum(1 for ch in grid if ch in "#=+"), 1)

        rendered = format_context_html(
            bd,
            label="General <dev>",
            model_label="Orchestrator (Neon)",
            session_billed_tokens=2_500_000,
            now=datetime(2027, 1, 2, 10, 0, tzinfo=timezone.utc),
        )
        self.assertIn("<b>🧠 Context — General &lt;dev&gt;</b>", rendered)
        self.assertIn("<b>Active:</b> <b>120K / 1.05M</b> (11.4%) · <i>929K free</i>", rendered)
        self.assertIn("Auto-compacts around ~524K (23% of ceiling)", rendered)
        self.assertIn("3 compactions · last Jan 02 07:47 · ~4.2K summary · 2 msgs / 45 steps since", rendered)
        self.assertIn("(+2 more)", rendered)
        self.assertIn("Session cumulative billed: 2.50M tok", rendered)
        self.assertIn("<code>#</code> <b>System, tools &amp; skills:</b>", rendered)
        self.assertIn("<code>=</code> <b>Tool calls &amp; outputs:</b>", rendered)
        self.assertIn("<code>+</code> <b>Agent responses:</b>", rendered)
        self.assertIn("<code>.</code> <b>Free space:</b>", rendered)
        self.assertIn("Total is exact from ACP", rendered)

        bd_cp = ContextBreakdown(
            conversation_id="abcdef12",
            model=None,
            used=None,
            size=1_048_576,
            size_estimated=True,
            auto_compact_ceiling=524_288,
            just_compacted=True,
            turn_busy=False,
            used_source="compacted",
            free=None,
            system_and_tools_tokens=0,
            rules_tokens=4_300,
            checkpoint_buffer_tokens=4_200,
            user_messages_tokens=0,
            user_messages_count=0,
            agent_responses_tokens=0,
            agent_responses_count=0,
            tool_calls_tokens=0,
            tool_calls_count=0,
            system_messages_tokens=0,
            system_messages_count=0,
            has_transcript_breakdown=False,
            checkpoint_count=1,
            last_checkpoint_at="2027-01-02T07:47:24Z",
            last_checkpoint_summary_tokens=4_200,
            steps_since_checkpoint=0,
            rule_files=(),
            workspace_files=(),
            artifact_files=(),
            skills_count=0,
            mcp_servers=(),
        )
        cp_grid = render_context_grid(bd_cp)
        self.assertEqual(cp_grid.replace("\n", ""), "." * 100)
        cp_html = format_context_html(bd_cp, label="General", model_label="Orchestrator (Neon)")
        self.assertIn("compacted — exact count updates on next turn", cp_html)
        self.assertIn("0 turns since", cp_html)

        bd_empty = ContextBreakdown(
            conversation_id=None,
            model=None,
            used=None,
            size=1_048_576,
            size_estimated=True,
            auto_compact_ceiling=524_288,
            just_compacted=False,
            turn_busy=False,
            used_source="none",
            free=1_048_576,
            system_and_tools_tokens=0,
            rules_tokens=1_000,
            checkpoint_buffer_tokens=0,
            user_messages_tokens=0,
            user_messages_count=0,
            agent_responses_tokens=0,
            agent_responses_count=0,
            tool_calls_tokens=0,
            tool_calls_count=0,
            system_messages_tokens=0,
            system_messages_count=0,
            has_transcript_breakdown=False,
            checkpoint_count=0,
            last_checkpoint_at=None,
            last_checkpoint_summary_tokens=None,
            steps_since_checkpoint=0,
            rule_files=(TrackedContextFile("AGENTS.md", "/tmp/AGENTS.md", 4000, 1000, "rule"),),
            workspace_files=(),
            artifact_files=(),
            skills_count=1,
            mcp_servers=(),
        )
        empty_html = format_context_html(bd_empty, label="NewTopic", model_label="Gemini Neon")
        self.assertIn("No active conversation in this topic yet.", empty_html)
        self.assertIn("<b>Window limit:</b> ~1.05M", empty_html)
        self.assertIn("<b>Rules:</b>", empty_html)


if __name__ == "__main__":
    unittest.main()
