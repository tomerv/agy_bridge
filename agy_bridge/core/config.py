"""Configuration loading and validation for the Antigravity Telegram Bridge."""

from __future__ import annotations

import json
import logging
import os
import shlex
from dataclasses import dataclass
from pathlib import Path
from typing import Any

EX_CONFIG = 78

DEFAULT_ENV_PATH = Path("/home/agy/.config/agy-bridge/bridge.env")
DEFAULT_CONFIG_PATH = Path("/home/agy/bridge/config.json")
DEFAULT_DB_PATH = Path("/home/agy/.local/share/agy-bridge/sessions.db")

_PLACEHOLDER_MARKERS = ("replace_me", "changeme", "your_", "example", "<token>")

DEFAULT_MODELS_CONFIG: dict[str, Any] = {
    "low_quota_threshold_percent": 20,
    "primary_group_name": "Gemini Models",
    "default_preset": "orchestrator-neon-medium-helium-medium",
    "fallback_preset": "orchestrator-opus-high-sonnet-medium",
    "presets": {
        "orchestrator-neon-medium-helium-medium": {
            "label": "Orchestrator: Neon Medium + Helium Medium",
            "model": "gemini-pro-orchestrator-neon",
            "orchestrator": {
                "planner": "Gemini Neon (Medium)",
                "executor": "Gemini Helium (Medium)",
            },
            "quota_group": "Gemini Models",
        },
        "orchestrator-neon-high-helium-high": {
            "label": "Orchestrator: Neon High + Helium High",
            "model": "gemini-pro-orchestrator-neon",
            "orchestrator": {
                "planner": "Gemini Neon (High)",
                "executor": "Gemini Helium (High)",
            },
            "quota_group": "Gemini Models",
        },
        "orchestrator-opus-high-sonnet-medium": {
            "label": "Orchestrator: Opus 5.5 High + Sonnet 5.5 Medium",
            "model": "gemini-pro-orchestrator-neon",
            "orchestrator": {
                "planner": "Claude Opus 5.5 (High)",
                "executor": "Claude Sonnet 5.5 (Medium)",
            },
            "quota_group": "Claude and GPT models",
        },
        "orchestrator-carbon-high-helium-high": {
            "label": "Orchestrator: Carbon High + Helium High",
            "model": "gemini-pro-orchestrator-neon",
            "orchestrator": {
                "planner": "Gemini Carbon (High)",
                "executor": "Gemini Helium (High)",
            },
            "quota_group": "Gemini Models",
        },
        "orchestrator-neon-medium-hydrogen-medium": {
            "label": "Orchestrator: Neon Medium + Hydrogen Medium",
            "model": "gemini-pro-orchestrator-neon",
            "orchestrator": {
                "planner": "Gemini Neon (Medium)",
                "executor": "Gemini Hydrogen (Medium)",
            },
            "quota_group": "Gemini Models",
        },
        "gemini-4-neon-high": {
            "label": "Gemini Neon (High)",
            "model": "gemini-4-neon-high",
            "quota_group": "Gemini Models",
        },
        "gemini-helium-high": {
            "label": "Gemini Helium (High)",
            "model": "gemini-helium-high",
            "quota_group": "Gemini Models",
        },
        "claude-opus-5-5-high": {
            "label": "Claude Opus 5.5 (High)",
            "model": "claude-opus-5-5-high",
            "quota_group": "Claude and GPT models",
        },
        "claude-sonnet-5-5-medium": {
            "label": "Claude Sonnet 5.5 (Medium)",
            "model": "claude-sonnet-5-5-medium",
            "quota_group": "Claude and GPT models",
        },
    },
}


def load_env_file(env_path: Path) -> None:
    """Populate os.environ from a dotenv file without overwriting existing keys."""
    if not env_path.is_file():
        return
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, val = line.split("=", 1)
        key = key.strip()
        val = val.strip()
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ('"', "'"):
            val = val[1:-1]
        if key and key not in os.environ:
            os.environ[key] = val


def is_placeholder(value: str) -> bool:
    """Return True if a secret env value is empty or still an example placeholder."""
    low = value.strip().lower()
    if not low:
        return True
    return any(marker in low for marker in _PLACEHOLDER_MARKERS)


def default_sock_path() -> Path:
    """Resolve the bridge Unix IPC socket path from env or XDG runtime dir."""
    env_sock = os.environ.get("AGY_BRIDGE_SOCK", "").strip()
    if env_sock:
        return Path(env_sock)
    runtime_dir = os.environ.get("XDG_RUNTIME_DIR", "").strip()
    if runtime_dir:
        return Path(runtime_dir) / "agy-bridge" / "bridge.sock"
    return Path(f"/run/user/{os.getuid()}") / "agy-bridge" / "bridge.sock"


@dataclass
class BridgeConfig:
    bot_token: str
    allowed_user_id: int
    allowed_chat_id: int
    workspaces_dir: Path
    db_path: Path
    sock_path: Path
    agy_bin: str
    agy_extra_args: list[str]
    api_base: str
    poll_timeout: int
    media_group_delay: float
    status_throttle: float
    sudo_bin: str
    systemctl_bin: str
    mid_turn_mode: str
    low_quota_threshold_percent: float
    primary_group_name: str
    default_preset: str
    fallback_preset: str
    model_presets: dict[str, dict[str, Any]]
    use_acp: bool = False
    acp_idle_timeout: float = 0.0
    message_burst_delay: float = 0.2
    trace_log_path: Path | None = None
    agy_update_check_interval: float = 0.0

    def preset_spec(self, preset_key: str) -> dict[str, Any]:
        """Build a normalized model_spec dictionary from a configured preset key."""
        raw = self.model_presets.get(preset_key)
        if not isinstance(raw, dict):
            return {"preset": preset_key, "label": preset_key, "model": preset_key}
        spec: dict[str, Any] = {
            "preset": preset_key,
            "label": str(raw.get("label") or preset_key),
            "model": str(raw.get("model") or ""),
        }
        if isinstance(raw.get("orchestrator"), dict):
            spec["orchestrator"] = dict(raw["orchestrator"])
        return spec

    @classmethod
    def from_env(
        cls,
        env_file: Path | None = None,
        config_file: Path | None = None,
    ) -> "BridgeConfig":
        target_env = env_file or Path(
            os.environ.get("AGY_BRIDGE_ENV", str(DEFAULT_ENV_PATH))
        )
        load_env_file(target_env)

        target_cfg = config_file or Path(
            os.environ.get("AGY_BRIDGE_CONFIG", str(DEFAULT_CONFIG_PATH))
        )
        raw_cfg: dict[str, Any] = {}
        if target_cfg.is_file():
            try:
                loaded = json.loads(target_cfg.read_text(encoding="utf-8"))
                if isinstance(loaded, dict):
                    raw_cfg = loaded
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON in {target_cfg}: {exc}") from exc

        errors: list[str] = []
        token = os.environ.get("TELEGRAM_BOT_TOKEN", "").strip()
        if is_placeholder(token) or ":" not in token:
            errors.append("TELEGRAM_BOT_TOKEN is missing or still a placeholder.")

        allowed_user_id = _parse_required_int("ALLOWED_USER_ID", errors)
        allowed_chat_id = _parse_required_int("ALLOWED_CHAT_ID", errors)

        if errors:
            raise ValueError(
                f"Configuration error in {target_env}:\n  - "
                + "\n  - ".join(errors)
                + "\nFill in valid Telegram credentials and restart agy-bridge.service."
            )

        models_cfg = dict(DEFAULT_MODELS_CONFIG)
        if isinstance(raw_cfg.get("models"), dict):
            user_models = raw_cfg["models"]
            for k in (
                "low_quota_threshold_percent",
                "primary_group_name",
                "default_preset",
                "fallback_preset",
            ):
                if k in user_models:
                    models_cfg[k] = user_models[k]
            if isinstance(user_models.get("presets"), dict):
                models_cfg["presets"] = user_models["presets"]

        extra_args_raw = os.environ.get("AGY_EXTRA_ARGS")
        if extra_args_raw is not None:
            extra_args = shlex.split(extra_args_raw) if extra_args_raw.strip() else []
        else:
            cfg_extra = raw_cfg.get("agy_extra_args", ["--dangerously-skip-permissions"])
            extra_args = [str(x) for x in cfg_extra] if isinstance(cfg_extra, list) else []

        log_level = os.environ.get(
            "AGY_LOG_LEVEL", str(raw_cfg.get("log_level", "INFO"))
        ).upper()
        logging.getLogger().setLevel(log_level)

        use_acp_env = os.environ.get("AGY_USE_ACP")
        if use_acp_env is not None:
            use_acp = use_acp_env.strip().lower() in ("1", "true", "yes", "on")
        else:
            use_acp = bool(raw_cfg.get("use_acp", False))

        db_path = Path(
            os.environ.get(
                "AGY_BRIDGE_DB",
                str(raw_cfg.get("db_path", str(DEFAULT_DB_PATH))),
            )
        )
        trace_env = os.environ.get("AGY_BRIDGE_TRACE_LOG")
        if trace_env is not None:
            raw_trace: Any = trace_env
        elif "trace_log_path" in raw_cfg:
            raw_trace = raw_cfg["trace_log_path"]
        else:
            raw_trace = str(db_path.parent / "trace.jsonl")

        if raw_trace is None:
            trace_log_path: Path | None = None
        else:
            trace_str = str(raw_trace).strip()
            trace_log_path = (
                None
                if not trace_str or trace_str.lower() in ("none", "off", "false", "0")
                else Path(trace_str)
            )

        return cls(
            bot_token=token,
            allowed_user_id=allowed_user_id,
            allowed_chat_id=allowed_chat_id,
            workspaces_dir=Path(
                os.environ.get(
                    "AGY_WORKSPACES_DIR",
                    str(raw_cfg.get("workspaces_dir", "/home/agy/workspaces")),
                )
            ),
            db_path=db_path,
            sock_path=default_sock_path(),
            agy_bin=os.environ.get(
                "AGY_BIN", str(raw_cfg.get("agy_bin", "/home/agy/.local/bin/agy"))
            ),
            agy_extra_args=extra_args,
            api_base=os.environ.get("TELEGRAM_API_BASE", "https://api.telegram.org"),
            poll_timeout=int(
                os.environ.get(
                    "AGY_POLL_TIMEOUT", raw_cfg.get("poll_timeout_seconds", 30)
                )
            ),
            media_group_delay=float(
                os.environ.get(
                    "AGY_MEDIA_GROUP_DELAY",
                    raw_cfg.get("media_group_delay_seconds", 0.8),
                )
            ),
            status_throttle=float(
                os.environ.get(
                    "AGY_STATUS_THROTTLE",
                    raw_cfg.get("status_throttle_seconds", 2.0),
                )
            ),
            sudo_bin=os.environ.get("AGY_SUDO_BIN", "sudo"),
            systemctl_bin=os.environ.get("AGY_SYSTEMCTL_BIN", "systemctl"),
            mid_turn_mode=os.environ.get(
                "AGY_MID_TURN_MODE",
                str(raw_cfg.get("mid_turn_mode", "send-immediately")),
            ).strip().lower(),
            low_quota_threshold_percent=float(
                os.environ.get(
                    "AGY_LOW_QUOTA_THRESHOLD",
                    models_cfg["low_quota_threshold_percent"],
                )
            ),
            primary_group_name=str(models_cfg["primary_group_name"]),
            default_preset=str(models_cfg["default_preset"]),
            fallback_preset=str(models_cfg["fallback_preset"]),
            model_presets=dict(models_cfg["presets"]),
            use_acp=use_acp,
            acp_idle_timeout=float(
                os.environ.get(
                    "AGY_ACP_IDLE_TIMEOUT",
                    raw_cfg.get("acp_idle_timeout_seconds", 0.0),
                )
            ),
            message_burst_delay=float(
                os.environ.get(
                    "AGY_MESSAGE_BURST_DELAY",
                    raw_cfg.get("message_burst_delay_seconds", 0.2),
                )
            ),
            trace_log_path=trace_log_path,
            agy_update_check_interval=max(
                0.0,
                float(
                    os.environ.get(
                        "AGY_UPDATE_CHECK_INTERVAL",
                        raw_cfg.get("agy_update_check_interval_seconds", 14400.0),
                    )
                ),
            ),
        )


def _parse_required_int(env_key: str, errors: list[str]) -> int:
    raw = os.environ.get(env_key, "").strip()
    if is_placeholder(raw):
        errors.append(f"{env_key} is missing or still a placeholder.")
        return 0
    try:
        return int(raw)
    except ValueError:
        errors.append(f"{env_key} must be an integer (got {raw!r}).")
        return 0
