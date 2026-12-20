"""Live model-pricing refresh (OpenRouter API) and per-call CLI/ACP USD cost calculation."""

from __future__ import annotations

import asyncio
import json
import os
import re
import tempfile
import urllib.request
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

OPENROUTER_MODELS_URL = "https://openrouter.ai/api/v1/models"
DEFAULT_PRICING_PATH = Path.home() / ".local" / "share" / "agy-bridge" / "model_pricing.json"

# Built-in fallback rates (global standard paid-tier USD/MTok), overridden by the
# shared 4-hour OpenRouter cache written by `agy-bridge`.
DEFAULT_MODEL_PRICING_PER_MTOK: dict[str, dict[str, float]] = {
    "gemini-helium": {"input": 1.50, "cache_read": 0.075, "output": 7.50},
    "gemini-4-hydrogen": {"input": 1.50, "cache_read": 0.075, "output": 7.50},
    "gemini-4-neon": {"input": 3.00, "cache_read": 0.15, "output": 15.00},
    "gemini-4-carbon": {"input": 4.00, "cache_read": 0.20, "output": 20.00},
    "claude-sonnet-5-5": {"input": 2.00, "cache_read": 0.10, "output": 10.00},
    "claude-opus-5-5": {"input": 4.00, "cache_read": 0.20, "output": 20.00},
}

_GEMINI_SHORTHAND_MAP = {
    "gemini-neon": "gemini-4-neon",
    "gemini-hydrogen": "gemini-4-hydrogen",
    "gemini-carbon": "gemini-4-carbon",
}

_TABLE_CACHE: dict[str, tuple[int, dict[str, dict[str, float]]]] = {}


@dataclass(frozen=True)
class PricingRefreshResult:
    """Outcome of a single live model-pricing refresh attempt."""

    ok: bool
    models_count: int = 0
    cache_path: str = str(DEFAULT_PRICING_PATH)
    updated_at: str | None = None
    error: str | None = None


def _parse_rate_per_mtok(raw: Any) -> float | None:
    if isinstance(raw, bool) or raw is None:
        return None
    try:
        val = float(raw)
    except (TypeError, ValueError):
        return None
    if val < 0:
        return None
    return round(val * 1_000_000.0, 6)


def parse_openrouter_models_payload(payload: Any) -> dict[str, dict[str, float]]:
    """Extract normalized USD/MTok rates for Gemini and Claude models from OpenRouter JSON."""
    if not isinstance(payload, dict):
        raise ValueError("OpenRouter payload must be a JSON object")
    data = payload.get("data")
    if not isinstance(data, list) or not data:
        raise ValueError("OpenRouter payload missing non-empty 'data' list")

    models: dict[str, dict[str, float]] = {}
    for item in data:
        if not isinstance(item, dict):
            continue
        raw_id = str(item.get("id") or "").strip().lower()
        if not raw_id or raw_id.startswith("~") or ":" in raw_id:
            continue
        if raw_id.startswith("google/gemini-"):
            canonical = raw_id[len("google/") :].replace(".", "-")
        elif raw_id.startswith("anthropic/claude-"):
            canonical = raw_id[len("anthropic/") :].replace(".", "-")
        else:
            continue

        pricing = item.get("pricing")
        if not isinstance(pricing, dict):
            continue
        in_rate = _parse_rate_per_mtok(pricing.get("prompt"))
        out_rate = _parse_rate_per_mtok(pricing.get("completion"))
        if in_rate is None or out_rate is None:
            continue
        if not (0.0 < in_rate < 100.0 and 0.0 < out_rate < 500.0):
            continue

        cache_rate = _parse_rate_per_mtok(pricing.get("input_cache_read"))
        if cache_rate is None:
            cache_rate = round(in_rate * 0.05, 6)
        if not (0.0 <= cache_rate <= in_rate):
            continue

        models[canonical] = {
            "input": in_rate,
            "cache_read": cache_rate,
            "output": out_rate,
        }

    if len(models) < 4 or not ({"gemini-helium", "gemini-4-hydrogen"} & models.keys()):
        raise ValueError(
            f"Refusing incomplete OpenRouter pricing payload (parsed {len(models)} models)"
        )
    return dict(sorted(models.items()))


def _atomic_write_json(path: Path, payload: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(prefix=".model_pricing.", suffix=".tmp", dir=str(path.parent))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, sort_keys=True)
            fh.write("\n")
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_name, path)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def refresh_model_pricing_sync(
    cache_path: Path = DEFAULT_PRICING_PATH,
    *,
    timeout: float = 15.0,
    url: str = OPENROUTER_MODELS_URL,
) -> PricingRefreshResult:
    """Fetch OpenRouter model pricing and atomically write the shared JSON cache."""
    target = Path(cache_path)
    try:
        req = urllib.request.Request(
            url,
            headers={"Accept": "application/json", "User-Agent": "agy-bridge-pricing/1.0"},
        )
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8")
        payload = json.loads(raw)
        models = parse_openrouter_models_payload(payload)
        updated_at = datetime.now(timezone.utc).isoformat(timespec="seconds")
        cache_doc = {
            "source": url,
            "updated_at": updated_at,
            "units": "usd_per_mtok",
            "models": models,
        }
        _atomic_write_json(target, cache_doc)
        return PricingRefreshResult(
            ok=True,
            models_count=len(models),
            cache_path=str(target),
            updated_at=updated_at,
        )
    except Exception as exc:
        return PricingRefreshResult(
            ok=False,
            cache_path=str(target),
            error=str(exc) or type(exc).__name__,
        )


async def refresh_model_pricing(
    cache_path: Path = DEFAULT_PRICING_PATH,
    *,
    timeout: float = 15.0,
    url: str = OPENROUTER_MODELS_URL,
) -> PricingRefreshResult:
    """Async wrapper running `refresh_model_pricing_sync` on a worker thread."""
    return await asyncio.to_thread(
        refresh_model_pricing_sync, cache_path, timeout=timeout, url=url
    )


def _resolve_cache_path(cache_path: Path | None) -> Path:
    if cache_path is not None:
        return Path(cache_path)
    env_override = os.environ.get("AGY_MODEL_PRICING_PATH", "").strip()
    if env_override:
        return Path(env_override)
    return DEFAULT_PRICING_PATH


def load_pricing_table(cache_path: Path | None = None) -> dict[str, dict[str, float]]:
    """Load merged USD/MTok pricing table (built-in defaults overridden by live cache)."""
    merged = {k: dict(v) for k, v in DEFAULT_MODEL_PRICING_PER_MTOK.items()}
    path = _resolve_cache_path(cache_path)
    path_key = str(path)
    try:
        mtime_ns = path.stat().st_mtime_ns
    except OSError:
        _TABLE_CACHE.pop(path_key, None)
        return merged

    cached = _TABLE_CACHE.get(path_key)
    if cached is not None and cached[0] == mtime_ns:
        return {k: dict(v) for k, v in cached[1].items()}

    try:
        doc = json.loads(path.read_text(encoding="utf-8"))
        raw_models = doc.get("models") if isinstance(doc, dict) else None
        if isinstance(raw_models, dict):
            for raw_k, raw_v in raw_models.items():
                if not isinstance(raw_v, dict):
                    continue
                k = str(raw_k).strip().lower()
                if not k:
                    continue
                in_r = raw_v.get("input")
                ca_r = raw_v.get("cache_read")
                out_r = raw_v.get("output")
                if any(
                    isinstance(x, bool) or not isinstance(x, (int, float))
                    for x in (in_r, ca_r, out_r)
                ):
                    continue
                if in_r <= 0 or out_r <= 0 or ca_r < 0 or ca_r > in_r:
                    continue
                merged[k] = {
                    "input": float(in_r),
                    "cache_read": float(ca_r),
                    "output": float(out_r),
                }
        _TABLE_CACHE[path_key] = (mtime_ns, {k: dict(v) for k, v in merged.items()})
    except (OSError, ValueError, TypeError):
        pass
    return merged


def normalize_model_key(model: str | None) -> str | None:
    """Normalize a model slug or display name to lowercase hyphenated canonical form."""
    if not model:
        return None
    raw = str(model).strip().lower()
    if not raw:
        return None
    cleaned = raw.replace(".", "-")
    cleaned = re.sub(r"[()]+", " ", cleaned)
    cleaned = re.sub(r"[^a-z0-9\-\s]+", "", cleaned)
    slug = re.sub(r"[\s\-]+", "-", cleaned).strip("-")
    if not slug:
        return None
    for short, full in _GEMINI_SHORTHAND_MAP.items():
        if slug == short or slug.startswith(short + "-"):
            return full + slug[len(short) :]
    return slug


def lookup_model_pricing(
    model: str | None, *, cache_path: Path | None = None
) -> tuple[str, dict[str, float]] | None:
    """Return `(pricing_model_prefix, rates_dict)` for a slug or display name, or `None`."""
    norm = normalize_model_key(model)
    if not norm:
        return None
    table = load_pricing_table(cache_path)
    for prefix in sorted(table.keys(), key=len, reverse=True):
        if norm == prefix or norm.startswith(prefix + "-") or norm.startswith(prefix):
            return prefix, dict(table[prefix])
    return None


def _pick_int(usage: dict[str, Any], *keys: str) -> int | None:
    for k in keys:
        val = usage.get(k)
        if isinstance(val, bool) or val is None:
            continue
        try:
            n = int(val)
        except (TypeError, ValueError):
            continue
        if n >= 0:
            return n
    return None


def extract_token_usage(usage: dict[str, Any] | None) -> dict[str, int | None] | None:
    """Normalize CLI, ACP, or short-key usage dicts into a canonical integer dict."""
    if not isinstance(usage, dict) or not usage:
        return None
    norm: dict[str, int | None] = {
        "input": _pick_int(usage, "input", "input_tokens", "inputTokens"),
        "cache_read": _pick_int(usage, "cache_read", "cache_read_tokens", "cachedReadTokens"),
        "output": _pick_int(usage, "output", "output_tokens", "outputTokens"),
        "thinking": _pick_int(usage, "thinking", "thinking_tokens", "thoughtTokens"),
        "total": _pick_int(usage, "total", "total_tokens", "totalTokens"),
    }
    if all(v is None for v in norm.values()):
        return None
    return norm


def _cost_for_rates(
    rates: dict[str, float],
    in_tok: int,
    cache_tok: int,
    out_tok: int,
    think_tok: int,
) -> dict[str, float]:
    input_usd = (in_tok * rates["input"]) / 1_000_000.0
    cache_read_usd = (cache_tok * rates["cache_read"]) / 1_000_000.0
    output_usd = (out_tok * rates["output"]) / 1_000_000.0
    think_clamped = min(think_tok, out_tok) if out_tok > 0 else 0
    thinking_usd = (think_clamped * rates["output"]) / 1_000_000.0
    visible_output_usd = (max(0, out_tok - think_clamped) * rates["output"]) / 1_000_000.0
    total_usd = input_usd + cache_read_usd + output_usd
    return {
        "input_usd": input_usd,
        "cache_read_usd": cache_read_usd,
        "output_usd": output_usd,
        "thinking_usd": thinking_usd,
        "visible_output_usd": visible_output_usd,
        "total_usd": total_usd,
    }


def _resolve_orchestrator_pair(
    model: str | None, model_spec: dict[str, Any] | None
) -> tuple[str, str] | None:
    orch = model_spec.get("orchestrator") if isinstance(model_spec, dict) else None
    if isinstance(orch, dict):
        planner = str(orch.get("planner") or "").strip()
        executor = str(orch.get("executor") or "").strip()
        if planner and executor:
            return (planner, executor)
    norm = normalize_model_key(model)
    if not norm or "orchestrator" not in norm:
        return None
    if "neon" in norm:
        return ("gemini-4-neon", "gemini-4-hydrogen")
    return ("gemini-4-carbon", "gemini-4-hydrogen")


def compute_token_cost(
    model: str | None,
    usage: dict[str, Any] | None,
    *,
    model_spec: dict[str, Any] | None = None,
    cache_path: Path | None = None,
) -> dict[str, Any] | None:
    """Compute exact USD cost breakdown (or midpoint range for Orchestrator turns).

    `output` / `output_tokens` / `outputTokens` already include thinking tokens, so thinking
    is reported only as a sub-breakdown of `output_usd` and is never double-counted.
    Returns `None` when both input and output counts are missing or pricing is unknown.
    """
    tok = extract_token_usage(usage)
    if tok is None or (tok["input"] is None and tok["output"] is None):
        return None

    in_tok = tok["input"] or 0
    cache_tok = tok["cache_read"] or 0
    out_tok = tok["output"] or 0
    think_tok = tok["thinking"] or 0

    orch_pair = _resolve_orchestrator_pair(model, model_spec)
    if orch_pair is not None:
        p_match = lookup_model_pricing(orch_pair[0], cache_path=cache_path)
        e_match = lookup_model_pricing(orch_pair[1], cache_path=cache_path)
        if p_match is None or e_match is None:
            return None
        p_prefix, p_rates = p_match
        e_prefix, e_rates = e_match
        p_cost = _cost_for_rates(p_rates, in_tok, cache_tok, out_tok, think_tok)
        e_cost = _cost_for_rates(e_rates, in_tok, cache_tok, out_tok, think_tok)
        min_usd = min(p_cost["total_usd"], e_cost["total_usd"])
        max_usd = max(p_cost["total_usd"], e_cost["total_usd"])
        mid_usd = (min_usd + max_usd) / 2.0
        return {
            "pricing_model": f"{p_prefix}+{e_prefix}",
            "rates_per_mtok": {
                "planner": p_rates,
                "executor": e_rates,
            },
            "input_usd": round((p_cost["input_usd"] + e_cost["input_usd"]) / 2.0, 6),
            "cache_read_usd": round((p_cost["cache_read_usd"] + e_cost["cache_read_usd"]) / 2.0, 6),
            "output_usd": round((p_cost["output_usd"] + e_cost["output_usd"]) / 2.0, 6),
            "thinking_usd": round((p_cost["thinking_usd"] + e_cost["thinking_usd"]) / 2.0, 6),
            "visible_output_usd": round(
                (p_cost["visible_output_usd"] + e_cost["visible_output_usd"]) / 2.0, 6
            ),
            "total_usd": round(mid_usd, 6),
            "min_usd": round(min_usd, 6),
            "max_usd": round(max_usd, 6),
            "estimated": abs(max_usd - min_usd) > 1e-12,
        }

    matched = lookup_model_pricing(model, cache_path=cache_path)
    if matched is None:
        return None
    prefix, rates = matched
    c = _cost_for_rates(rates, in_tok, cache_tok, out_tok, think_tok)
    return {
        "pricing_model": prefix,
        "rates_per_mtok": rates,
        "input_usd": round(c["input_usd"], 6),
        "cache_read_usd": round(c["cache_read_usd"], 6),
        "output_usd": round(c["output_usd"], 6),
        "thinking_usd": round(c["thinking_usd"], 6),
        "visible_output_usd": round(c["visible_output_usd"], 6),
        "total_usd": round(c["total_usd"], 6),
        "estimated": False,
    }
