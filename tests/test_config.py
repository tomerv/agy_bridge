"""Unit tests for config.py."""

from __future__ import annotations

import json
import os
import subprocess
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

from agy_bridge.core.config import (  # noqa: E402
    DEFAULT_DB_PATH,
    DEFAULT_ENV_PATH,
    EX_CONFIG,
    BridgeConfig,
    is_placeholder,
    load_env_file,
)


class ConfigTest(unittest.TestCase):
    def test_load_env_file_parses_quotes_exports_and_preserves_existing(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            env_path = Path(td) / "test.env"
            env_path.write_text(
                "# comment\n"
                "export TEST_CFG_A='alpha'\n"
                'TEST_CFG_B="beta=gamma"\n'
                "TEST_CFG_EXISTING=from_file\n",
                encoding="utf-8",
            )
            os.environ["TEST_CFG_EXISTING"] = "already_set"
            try:
                load_env_file(env_path)
                self.assertEqual(os.environ.get("TEST_CFG_A"), "alpha")
                self.assertEqual(os.environ.get("TEST_CFG_B"), "beta=gamma")
                self.assertEqual(os.environ.get("TEST_CFG_EXISTING"), "already_set")
            finally:
                for k in ("TEST_CFG_A", "TEST_CFG_B", "TEST_CFG_EXISTING"):
                    os.environ.pop(k, None)

    def test_is_placeholder(self) -> None:
        self.assertTrue(is_placeholder(""))
        self.assertTrue(is_placeholder("REPLACE_ME"))
        self.assertTrue(is_placeholder("your_token_here"))
        self.assertFalse(is_placeholder("123456:ABC-DEF"))

    def test_from_env_defaults_and_config_json_overrides(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            env_file = Path(td) / "bridge.env"
            env_file.write_text(
                "TELEGRAM_BOT_TOKEN=123:XYZ\nALLOWED_USER_ID=42\nALLOWED_CHAT_ID=-10099\n",
                encoding="utf-8",
            )
            cfg_file = Path(td) / "config.json"
            cfg_file.write_text(
                json.dumps(
                    {
                        "agy_extra_args": ["--dangerously-skip-permissions", "--effort", "high"],
                        "models": {"low_quota_threshold_percent": 35},
                    }
                ),
                encoding="utf-8",
            )
            saved = {
                k: os.environ.pop(k)
                for k in (
                    "TELEGRAM_BOT_TOKEN",
                    "ALLOWED_USER_ID",
                    "ALLOWED_CHAT_ID",
                    "AGY_BRIDGE_DB",
                    "AGY_EXTRA_ARGS",
                    "AGY_LOW_QUOTA_THRESHOLD",
                    "AGY_UPDATE_CHECK_INTERVAL",
                )
                if k in os.environ
            }
            try:
                cfg = BridgeConfig.from_env(env_file=env_file, config_file=cfg_file)
                self.assertEqual(cfg.db_path, DEFAULT_DB_PATH)
                self.assertEqual(cfg.low_quota_threshold_percent, 35.0)
                self.assertEqual(cfg.agy_extra_args, ["--dangerously-skip-permissions", "--effort", "high"])
                self.assertEqual(cfg.agy_update_check_interval, 14400.0)
                self.assertEqual(DEFAULT_ENV_PATH, Path("/home/agy/.config/agy-bridge/bridge.env"))
                fallback_spec = cfg.preset_spec("unknown-preset")
                self.assertEqual(fallback_spec["model"], "unknown-preset")

                cfg_file.write_text(
                    json.dumps({"agy_update_check_interval_seconds": 3600}),
                    encoding="utf-8",
                )
                cfg_custom = BridgeConfig.from_env(env_file=env_file, config_file=cfg_file)
                self.assertEqual(cfg_custom.agy_update_check_interval, 3600.0)

                os.environ["AGY_UPDATE_CHECK_INTERVAL"] = "600"
                cfg_env = BridgeConfig.from_env(env_file=env_file, config_file=cfg_file)
                self.assertEqual(cfg_env.agy_update_check_interval, 600.0)
            finally:
                os.environ.pop("AGY_UPDATE_CHECK_INTERVAL", None)
                os.environ.update(saved)

    def test_invalid_json_in_config_raises(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            env_file = Path(td) / "bridge.env"
            env_file.write_text(
                "TELEGRAM_BOT_TOKEN=123:XYZ\nALLOWED_USER_ID=42\nALLOWED_CHAT_ID=-10099\n",
                encoding="utf-8",
            )
            cfg_file = Path(td) / "config.json"
            cfg_file.write_text("{not valid json", encoding="utf-8")
            with self.assertRaises(ValueError):
                BridgeConfig.from_env(env_file=env_file, config_file=cfg_file)

    def test_ex_config_exit_code_on_placeholders(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            env_file = Path(td) / "bridge.env"
            env_file.write_text(
                "TELEGRAM_BOT_TOKEN=REPLACE_ME\nALLOWED_USER_ID=abc\nALLOWED_CHAT_ID=REPLACE_ME\n",
                encoding="utf-8",
            )
            env_copy = os.environ.copy()
            for k in ("TELEGRAM_BOT_TOKEN", "ALLOWED_USER_ID", "ALLOWED_CHAT_ID"):
                env_copy.pop(k, None)
            env_copy["AGY_BRIDGE_ENV"] = str(env_file)
            res = subprocess.run(
                [sys.executable, str(BRIDGE_DIR / "bridge.py")],
                env=env_copy,
                capture_output=True,
                text=True,
                timeout=10,
            )
            self.assertEqual(res.returncode, EX_CONFIG)
            self.assertIn("TELEGRAM_BOT_TOKEN", res.stderr)
            self.assertIn("ALLOWED_USER_ID", res.stderr)


if __name__ == "__main__":
    unittest.main()
