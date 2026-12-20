#!/usr/bin/env python3
"""Generate a standalone, un-post-processed side-by-side HTML timeline from agy-bridge trace.jsonl."""

from __future__ import annotations

import argparse
from dataclasses import dataclass, field
from datetime import datetime
import json
from pathlib import Path
import re
import sys
from typing import Any

BRIDGE_DIR = Path(__file__).resolve().parent.parent
if str(BRIDGE_DIR) not in sys.path:
    sys.path.insert(0, str(BRIDGE_DIR))

from agy_bridge.agy.runner import TurnProgressTracker, _decode_transcript_arg  # noqa: E402
from agy_bridge.core.trace import preview_text  # noqa: E402
from agy_bridge.telegram.helpers import markdown_to_telegram_html  # noqa: E402

DEFAULT_TRACE_PATH = Path("/home/agy/.local/share/agy-bridge/trace.jsonl")
DEFAULT_BRAIN_DIR = Path("/home/agy/.gemini/antigravity-cli/brain")
DEFAULT_OUT_DIR = Path("/home/agy/workspaces/general/outbox")

_ARROW_RE = re.compile(r"(^|\n)(?:↳|→) ")


@dataclass
class TurnWindow:
    tid: int | None
    msg_id: int | None
    start_idx: int  # 0-based line index in raw trace list
    end_idx: int
    start_ts: str
    end_ts: str
    start_mono: float
    end_mono: float
    preview: str
    sid: str | None = None
    completed: bool = False
    end_event: str = ""
    status_msg_ids: set[int] = field(default_factory=set)
    active_status_msg_id: int | None = None
    replaced_status_id: int | None = None
    seen_turn_end: bool = False
    seen_final_send: bool = False
    event_count: int = 0


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>__PAGE_TITLE__</title>
<style>
  :root {
    --bg: #f8f7f4;
    --surface: #ffffff;
    --surface-muted: #f2efe9;
    --surface-hover: #fbfaf7;
    --border: #e4e0d8;
    --border-strong: #cdc7bc;
    --ink: #18181b;
    --ink-muted: #57534e;
    --ink-faint: #78716c;

    /* agy Wire Stream Categories */
    --c-setup: #64748b;
    --c-setup-bg: #f4f6f8;
    --c-thought: #7c3aed;
    --c-thought-bg: #f7f3ff;
    --c-usage: #0284c7;
    --c-usage-bg: #f3f9fd;
    --c-search: #0284c7;
    --c-search-bg: #f0f9ff;
    --c-read: #0d9488;
    --c-read-bg: #f0fdfa;
    --c-write: #b45309;
    --c-write-bg: #fef9ef;
    --c-cmd: #2457a7;
    --c-cmd-bg: #f3f7fd;
    --c-plan: #9333ea;
    --c-plan-bg: #faf5ff;
    --c-response: #059669;
    --c-response-bg: #ecfdf5;
    --c-silence: #a8a29e;
    --c-silence-bg: #fafaf9;

    /* Telegram Categories */
    --c-tg-user: #475569;
    --c-tg-user-bg: #f4f6f8;
    --c-tg-init: #4f46e5;
    --c-tg-init-bg: #f3f4ff;
    --c-tg-apply: #2457a7;
    --c-tg-apply-bg: #f3f7fd;
    --c-tg-throttle: #b45309;
    --c-tg-throttle-bg: #fff8ed;
    --c-tg-phase: #0f766e;
    --c-tg-phase-bg: #f0fdfa;
    --c-tg-final: #059669;
    --c-tg-final-bg: #ecfdf5;

    --axis-w: 88px;
    --radius: 7px;
    --shadow-sm: 0 1px 2px rgba(24, 24, 27, 0.05);
    --shadow-md: 0 6px 20px rgba(24, 24, 27, 0.08);
    --font-sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, "Helvetica Neue", Arial, sans-serif;
    --font-serif: Georgia, "Times New Roman", Times, serif;
    --font-mono: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace;
  }

  *, *::before, *::after {
    box-sizing: border-box;
  }

  html, body {
    margin: 0;
    padding: 0;
    background: var(--bg);
    color: var(--ink);
    font-family: var(--font-sans);
    line-height: 1.4;
    -webkit-font-smoothing: antialiased;
  }

  .page {
    max-width: 1180px;
    margin: 0 auto;
    padding: 24px 18px 56px;
  }

  /* Header */
  .hero {
    display: flex;
    flex-wrap: wrap;
    justify-content: space-between;
    align-items: flex-end;
    gap: 16px;
    margin-bottom: 18px;
    padding-bottom: 16px;
    border-bottom: 1px solid var(--border-strong);
  }

  .hero-title {
    margin: 0 0 6px;
    font-family: var(--font-serif);
    font-size: clamp(1.3rem, 2.5vw, 1.9rem);
    font-weight: 700;
    letter-spacing: -0.02em;
    color: var(--ink);
  }

  .hero-sub {
    margin: 0;
    color: var(--ink-muted);
    font-size: 0.91rem;
    max-width: 74ch;
  }

  .hero-sub code {
    font-family: var(--font-mono);
    font-size: 0.84em;
    background: var(--surface-muted);
    padding: 1px 5px;
    border-radius: 4px;
  }

  .hero-stats {
    display: flex;
    gap: 12px;
    flex-wrap: wrap;
    font-variant-numeric: tabular-nums;
  }

  .stat-pill {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: var(--radius);
    padding: 7px 12px;
    box-shadow: var(--shadow-sm);
  }

  .stat-num {
    font-size: 1.02rem;
    font-weight: 700;
    display: block;
    line-height: 1.15;
  }

  .stat-label {
    font-size: 0.7rem;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--ink-faint);
  }

  /* Controls & Legend */
  .toolbar {
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 10px;
    padding: 12px 14px;
    margin-bottom: 12px;
    box-shadow: var(--shadow-sm);
    display: flex;
    flex-direction: column;
    gap: 10px;
  }

  .controls-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px 14px;
  }

  .control-group {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 7px;
  }

  .control-label {
    font-size: 0.74rem;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--ink-faint);
    margin-right: 2px;
  }

  .seg-group {
    display: inline-flex;
    flex-wrap: wrap;
    background: var(--surface-muted);
    border: 1px solid var(--border);
    border-radius: 7px;
    padding: 2px;
    gap: 2px;
    max-width: 100%;
  }

  .seg-btn {
    border: none;
    background: transparent;
    color: var(--ink-muted);
    font-family: inherit;
    font-size: 0.79rem;
    font-weight: 500;
    padding: 4px 9px;
    border-radius: 5px;
    cursor: pointer;
    transition: background-color 0.14s ease, color 0.14s ease, box-shadow 0.14s ease;
    white-space: nowrap;
  }

  .seg-btn:hover {
    color: var(--ink);
  }

  .seg-btn.active {
    background: var(--surface);
    color: var(--ink);
    font-weight: 600;
    box-shadow: 0 1px 2px rgba(0, 0, 0, 0.08);
  }

  .slider-wrap {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    font-size: 0.77rem;
    color: var(--ink-muted);
    font-variant-numeric: tabular-nums;
  }

  .slider-wrap input[type="range"] {
    width: 112px;
    accent-color: #2457a7;
    cursor: pointer;
  }

  .jump-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px;
    padding-top: 8px;
    border-top: 1px solid var(--border);
  }

  .jump-btn {
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--ink-muted);
    border-radius: 999px;
    padding: 3px 10px;
    font-size: 0.74rem;
    font-family: inherit;
    font-variant-numeric: tabular-nums;
    cursor: pointer;
    transition: border-color 0.14s ease, color 0.14s ease, background-color 0.14s ease;
  }

  .jump-btn:hover {
    border-color: var(--ink);
    color: var(--ink);
    background: var(--surface);
  }

  .legend-row {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 8px 18px;
    padding-top: 8px;
    border-top: 1px solid var(--border);
    font-size: 0.75rem;
    color: var(--ink-muted);
  }

  .legend-side {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 11px;
  }

  .legend-title {
    font-weight: 600;
    color: var(--ink);
  }

  .legend-item {
    display: inline-flex;
    align-items: center;
    gap: 5px;
  }

  .swatch {
    width: 10px;
    height: 10px;
    border-radius: 3px;
    display: inline-block;
    flex-shrink: 0;
  }

  .swatch.dashed {
    border: 1px dashed #78716c;
    background: var(--c-silence-bg);
  }

  .swatch.point-bar {
    background: linear-gradient(to bottom, var(--c-thought) 0%, var(--c-thought) 38%, #ede9fe 38%, #ede9fe 100%);
  }

  /* Sticky Overlap Inspector + Column Headers */
  .sticky-dock {
    position: sticky;
    top: 0;
    z-index: 40;
    margin-bottom: 0;
    border: 1px solid var(--border-strong);
    border-radius: 10px 10px 0 0;
    overflow: hidden;
    box-shadow: var(--shadow-sm);
    background: var(--surface);
  }

  .inspector {
    background: var(--surface);
    padding: 8px 14px;
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 7px 14px;
    min-height: 44px;
  }

  .inspector-main {
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    gap: 6px 10px;
    min-width: 0;
    flex: 1 1 340px;
  }

  .inspector-badge {
    font-size: 0.69rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    padding: 2px 7px;
    border-radius: 4px;
    background: var(--surface-muted);
    color: var(--ink-muted);
    flex-shrink: 0;
  }

  .inspector-badge.locked {
    background: #18181b;
    color: #ffffff;
  }

  .inspector-summary {
    font-size: 0.83rem;
    color: var(--ink);
    font-variant-numeric: tabular-nums;
  }

  .inspector-detail {
    width: 100%;
    font-size: 0.76rem;
    line-height: 1.38;
    color: var(--ink-muted);
    white-space: pre-wrap;
    word-break: break-word;
    overflow-wrap: anywhere;
    font-family: var(--font-sans);
    max-height: 2.8em;
    overflow: hidden;
  }

  .inspector-detail.is-locked {
    max-height: 170px;
    overflow-y: auto;
    padding: 7px 10px;
    background: var(--bg);
    border: 1px solid var(--border);
    border-radius: 6px;
    color: var(--ink);
  }

  .inspector-detail code {
    font-family: var(--font-mono);
    font-size: 0.9em;
    background: rgba(24, 24, 27, 0.07);
    padding: 0 3px;
    border-radius: 3px;
  }

  .inspector-overlaps {
    display: flex;
    flex-wrap: wrap;
    gap: 5px;
    align-items: center;
  }

  .overlap-chip {
    border: 1px solid var(--border);
    background: var(--bg);
    color: var(--ink);
    border-radius: 999px;
    padding: 2px 9px;
    font-size: 0.73rem;
    font-family: inherit;
    cursor: pointer;
    font-variant-numeric: tabular-nums;
    transition: border-color 0.14s ease, background-color 0.14s ease;
  }

  .overlap-chip:hover {
    border-color: var(--ink);
    background: var(--surface);
  }

  .clear-lock-btn {
    border: 1px solid var(--border);
    background: var(--surface);
    color: var(--ink-muted);
    border-radius: 5px;
    padding: 3px 9px;
    font-size: 0.74rem;
    font-family: inherit;
    cursor: pointer;
  }

  .clear-lock-btn:hover {
    color: var(--ink);
    border-color: var(--border-strong);
  }

  .event-nav {
    display: inline-flex;
    align-items: center;
    background: var(--surface-muted);
    border: 1px solid var(--border);
    border-radius: 7px;
    padding: 2px;
    gap: 2px;
    flex-shrink: 0;
  }

  .nav-btn {
    border: none;
    background: transparent;
    color: var(--ink);
    font-family: inherit;
    font-size: 0.74rem;
    font-weight: 600;
    padding: 3px 8px;
    border-radius: 5px;
    cursor: pointer;
    white-space: nowrap;
    transition: background-color 0.14s ease, color 0.14s ease, box-shadow 0.14s ease;
  }

  .nav-btn:hover:not(:disabled) {
    background: var(--surface);
    box-shadow: 0 1px 2px rgba(0, 0, 0, 0.08);
  }

  .nav-btn:disabled {
    color: var(--ink-faint);
    opacity: 0.45;
    cursor: default;
  }

  .nav-counter {
    font-size: 0.71rem;
    font-weight: 600;
    color: var(--ink-muted);
    font-variant-numeric: tabular-nums;
    padding: 0 5px;
    min-width: 46px;
    text-align: center;
    white-space: nowrap;
  }

  /* Table Frame & Headers */
  .timeline-frame {
    background: var(--surface);
    border: 1px solid var(--border-strong);
    border-top: none;
    border-radius: 0 0 10px 10px;
    overflow: hidden;
    box-shadow: var(--shadow-md);
  }

  .col-headers {
    display: grid;
    grid-template-columns: minmax(0, 1fr) var(--axis-w) minmax(0, 1fr);
    background: var(--surface-muted);
    border-top: 1px solid var(--border);
    font-size: 0.77rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.055em;
    color: var(--ink);
  }

  .col-head {
    padding: 8px 14px;
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
  }

  .col-head.axis {
    justify-content: center;
    padding: 8px 4px;
    border-left: 1px solid var(--border);
    border-right: 1px solid var(--border);
    color: var(--ink-muted);
  }

  .col-sub {
    font-size: 0.7rem;
    font-weight: 500;
    color: var(--ink-faint);
    text-transform: none;
    letter-spacing: 0;
  }

  /* Proportional Timeline Stage */
  .timeline-stage {
    position: relative;
    display: grid;
    grid-template-columns: minmax(0, 1fr) var(--axis-w) minmax(0, 1fr);
    background: var(--surface);
    user-select: none;
  }

  .lane {
    position: relative;
    min-width: 0;
  }

  .axis-lane {
    position: relative;
    border-left: 1px solid var(--border);
    border-right: 1px solid var(--border);
    background: #faf9f6;
  }

  /* Gridlines Layer */
  .gridlines-layer {
    position: absolute;
    inset: 0;
    pointer-events: none;
    z-index: 1;
  }

  .gridline {
    position: absolute;
    left: 0;
    right: 0;
    height: 1px;
  }

  .gridline.minor {
    background: rgba(24, 24, 27, 0.045);
  }

  .gridline.mid {
    background: rgba(24, 24, 27, 0.10);
  }

  .gridline.major {
    background: rgba(24, 24, 27, 0.18);
  }

  .gridline.edge {
    background: rgba(24, 24, 27, 0.28);
  }

  /* Axis Labels & Transition Ticks */
  .axis-label {
    position: absolute;
    left: 50%;
    transform: translate(-50%, -50%);
    padding: 0 4px;
    background: #faf9f6;
    font-size: 0.69rem;
    font-variant-numeric: tabular-nums;
    color: var(--ink-faint);
    line-height: 1.15;
    text-align: center;
    white-space: nowrap;
    z-index: 2;
  }

  .axis-label.major {
    font-weight: 700;
    color: var(--ink);
    font-size: 0.73rem;
  }

  .axis-label.edge {
    font-weight: 700;
    color: var(--ink-muted);
    font-size: 0.7rem;
  }

  .axis-wall {
    display: block;
    font-size: 0.59rem;
    font-weight: 400;
    color: var(--ink-faint);
  }

  .axis-tick {
    position: absolute;
    height: 1.5px;
    width: 7px;
    z-index: 3;
    pointer-events: none;
    opacity: 0.8;
  }

  .axis-tick.left {
    left: 0;
    transform: translateY(-0.75px);
  }

  .axis-tick.right {
    right: 0;
    transform: translateY(-0.75px);
  }

  /* Blocks */
  .stream-card {
    position: absolute;
    left: 6px;
    right: 6px;
    border-radius: 5px;
    border: 1px solid rgba(24, 24, 27, 0.12);
    background: var(--card-bg, #ffffff);
    overflow: hidden;
    cursor: pointer;
    z-index: 2;
    transition: opacity 0.15s ease, box-shadow 0.15s ease, border-color 0.15s ease;
    font-variant-numeric: tabular-nums;
  }

  .lane-left .stream-card {
    border-right: 4px solid var(--accent);
  }

  .lane-right .stream-card {
    border-left: 4px solid var(--accent);
  }

  /* Silent Gap Intervals (zero durational tool/setup running) */
  .lane-left .stream-card.is-silence {
    border: 1px dashed rgba(120, 113, 108, 0.36);
    border-right: 2px dashed rgba(120, 113, 108, 0.48);
    background: repeating-linear-gradient(
      -45deg,
      #fafaf9,
      #fafaf9 8px,
      #f5f4f0 8px,
      #f5f4f0 16px
    );
  }

  .stream-card.is-silence .card-inner {
    height: auto;
    padding: 2px 10px;
  }

  .stream-card.is-silence .card-title {
    font-style: italic;
    font-weight: 600;
    font-size: 0.76rem;
    color: var(--ink-faint);
  }

  .stream-card.is-silence .card-times {
    font-size: 0.68rem;
    color: var(--ink-faint);
  }

  /* Zero-duration ACP Wire Point Events (Layer 2 in #laneLeft) */
  .points-layer {
    position: absolute;
    inset: 0;
    pointer-events: none;
    z-index: 6;
  }

  .point-hairline {
    position: absolute;
    left: 6px;
    right: 0;
    height: 1.5px;
    background: var(--accent);
    opacity: 0.72;
    pointer-events: none;
    z-index: 6;
    transition: opacity 0.14s ease, height 0.14s ease;
  }

  .point-hairline .point-dot {
    position: absolute;
    right: -3.5px;
    top: 50%;
    width: 7px;
    height: 7px;
    border-radius: 999px;
    background: var(--accent);
    border: 1.5px solid #ffffff;
    transform: translateY(-50%);
    box-shadow: 0 0 0 1px rgba(24, 24, 27, 0.15);
  }

  .point-hairline.is-selected,
  .point-hairline.is-overlap {
    opacity: 1;
    height: 2.5px;
    z-index: 9;
  }

  .point-hairline.is-dimmed {
    opacity: 0.22;
  }

  .point-leader {
    position: absolute;
    left: 11px;
    width: 2px;
    background: var(--accent);
    opacity: 0.45;
    pointer-events: none;
    z-index: 6;
  }

  .point-leader.is-dimmed {
    opacity: 0.18;
  }

  .point-callout {
    position: absolute;
    left: 15px;
    right: 12px;
    border-radius: 5px;
    border: 1px solid rgba(24, 24, 27, 0.14);
    border-left: 3.5px solid var(--accent);
    background: #ffffff;
    box-shadow: 0 1px 3px rgba(24, 24, 27, 0.08);
    padding: 0 7px;
    line-height: 1.15;
    display: flex;
    flex-direction: column;
    justify-content: center;
    overflow: hidden;
    cursor: pointer;
    pointer-events: auto;
    z-index: 7;
    font-variant-numeric: tabular-nums;
    transition: opacity 0.14s ease, box-shadow 0.14s ease, border-color 0.14s ease;
  }

  .point-callout.has-preview {
    padding: 4px 7px;
    justify-content: flex-start;
  }

  .point-callout.is-sliver-callout {
    background: var(--card-bg, #ffffff);
    border-left-width: 4px;
  }

  .point-callout:hover {
    z-index: 10;
    border-color: rgba(24, 24, 27, 0.36);
    box-shadow: 0 2px 8px rgba(24, 24, 27, 0.14);
  }

  .point-callout.is-selected {
    z-index: 11;
    border-color: var(--accent);
    box-shadow: 0 0 0 2px var(--accent), 0 4px 12px rgba(24, 24, 27, 0.16);
  }

  .point-callout.is-overlap {
    z-index: 9;
    border-color: rgba(180, 83, 9, 0.65);
    background: #fffdf8;
  }

  .point-callout.is-dimmed {
    opacity: 0.34;
  }

  .point-callout.is-fold {
    border-left-style: dashed;
    background: #f7f7f8;
  }

  .pt-top {
    display: flex;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
    min-width: 0;
    line-height: 1.15;
  }

  .pt-title-wrap {
    display: flex;
    align-items: baseline;
    gap: 5px;
    min-width: 0;
    overflow: hidden;
  }

  .pt-bullet {
    color: var(--accent);
    font-size: 0.72rem;
    line-height: 1;
    flex-shrink: 0;
  }

  .pt-title {
    font-weight: 700;
    font-size: 0.72rem;
    line-height: 1.15;
    color: var(--ink);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .pt-subord {
    font-size: 0.66rem;
    font-weight: 600;
    line-height: 1.15;
    color: var(--ink-faint);
    white-space: nowrap;
    flex-shrink: 0;
  }

  .pt-time {
    font-size: 0.66rem;
    font-weight: 600;
    line-height: 1.15;
    color: var(--ink-muted);
    white-space: nowrap;
    flex-shrink: 0;
  }

  .pt-preview {
    font-size: 0.67rem;
    line-height: 1.22;
    color: var(--ink-muted);
    display: -webkit-box;
    -webkit-line-clamp: 2;
    -webkit-box-orient: vertical;
    overflow: hidden;
    margin-top: 2px;
  }

  .point-callout.pt-in-tool {
    left: auto;
    right: 10px;
    max-width: 62%;
    background: rgba(255, 255, 255, 0.94);
  }

  .point-slice {
    position: absolute;
    left: 0;
    right: 0;
    height: 2px;
    background: #b45309;
    pointer-events: none;
    z-index: 3;
  }

  .stream-card:hover {
    z-index: 6;
    border-color: rgba(24, 24, 27, 0.36);
    box-shadow: 0 2px 8px rgba(24, 24, 27, 0.10);
  }

  .stream-card.is-selected {
    z-index: 8;
    border-color: var(--accent);
    box-shadow: 0 0 0 2px var(--accent), 0 4px 12px rgba(24, 24, 27, 0.14);
  }

  .stream-card.is-overlap {
    z-index: 5;
    border-color: rgba(24, 24, 27, 0.34);
  }

  .stream-card.is-dimmed {
    opacity: 0.36;
  }

  /* Overlap Slice overlay on counterpart cards */
  .overlap-slice {
    position: absolute;
    left: 0;
    right: 0;
    background: rgba(217, 119, 6, 0.16);
    border-top: 1.5px solid rgba(180, 83, 9, 0.75);
    border-bottom: 1.5px solid rgba(180, 83, 9, 0.75);
    pointer-events: none;
    z-index: 1;
  }

  /* Inner event ticks/annotations */
  .inner-events {
    position: absolute;
    inset: 0;
    pointer-events: none;
    z-index: 1;
  }

  .inner-tick {
    position: absolute;
    right: 0;
    left: 0;
    border-top: 1px dashed rgba(124, 58, 237, 0.24);
    padding: 2px 10px 2px;
    overflow: hidden;
  }

  .inner-tick.is-clipped::after {
    content: "";
    position: absolute;
    left: 0;
    right: 0;
    bottom: 0;
    height: 10px;
    background: linear-gradient(to bottom, transparent, var(--card-bg, #ffffff));
    pointer-events: none;
  }

  .inner-tick.usage {
    border-top: 1px dotted rgba(2, 132, 199, 0.36);
    display: flex;
    justify-content: flex-end;
    padding-top: 1px;
    overflow: visible;
  }

  .inner-tick.msg-chunk {
    border-top: 1px solid rgba(5, 150, 105, 0.20);
    padding: 0 8px;
  }

  .inner-tick-text {
    display: block;
    font-size: 0.72rem;
    line-height: 1.32;
    color: var(--ink-muted);
    white-space: pre-wrap;
    word-break: break-word;
    overflow-wrap: anywhere;
  }

  .inner-tick.usage .inner-tick-text {
    display: inline-block;
    background: rgba(255, 255, 255, 0.88);
    color: #0369a1;
    font-weight: 600;
    font-size: 0.64rem;
    padding: 0 4px;
    border-radius: 3px;
  }

  .inner-tick.msg-chunk .inner-tick-text {
    font-size: 0.64rem;
    color: #047857;
    background: rgba(255, 255, 255, 0.86);
    padding: 0 3px;
    border-radius: 3px;
    float: right;
  }

  /* Card Content */
  .card-inner {
    position: relative;
    z-index: 2;
    height: 100%;
    width: 100%;
    padding: 6px 10px;
    display: flex;
    flex-direction: column;
    justify-content: flex-start;
    gap: 2px;
    min-width: 0;
  }

  .card-top {
    display: flex;
    align-items: baseline;
    justify-content: space-between;
    gap: 8px;
    min-width: 0;
    flex-shrink: 0;
  }

  .card-title-wrap {
    display: flex;
    align-items: baseline;
    gap: 6px;
    min-width: 0;
    overflow: hidden;
  }

  .card-title {
    font-weight: 700;
    font-size: 0.87rem;
    color: var(--ink);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .card-subord {
    font-size: 0.71rem;
    font-weight: 600;
    color: var(--ink-faint);
    flex-shrink: 0;
  }

  .kind-tag {
    font-size: 0.67rem;
    font-weight: 600;
    padding: 1px 6px;
    border-radius: 999px;
    border: 1px solid rgba(24, 24, 27, 0.12);
    background: rgba(255, 255, 255, 0.82);
    color: var(--accent);
    white-space: nowrap;
    flex-shrink: 0;
  }

  .card-times {
    font-size: 0.74rem;
    color: var(--ink-muted);
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
    flex-shrink: 0;
  }

  .card-dur {
    color: var(--ink-faint);
  }

  .card-body {
    position: relative;
    flex: 1 1 0;
    min-height: 0;
    overflow: hidden;
    margin-top: 3px;
    font-size: 0.74rem;
    line-height: 1.35;
    color: var(--ink-muted);
    white-space: pre-wrap;
    word-break: break-word;
    overflow-wrap: anywhere;
  }

  .stream-card.has-chunk-marks .card-body {
    padding-right: 124px;
  }

  .card-body.mono-body {
    font-family: var(--font-mono);
    font-size: 0.70rem;
    line-height: 1.32;
  }

  .card-body strong {
    color: var(--ink);
    font-weight: 600;
  }

  .card-body code {
    font-family: var(--font-mono);
    font-size: 0.9em;
    background: rgba(24, 24, 27, 0.06);
    padding: 0 3px;
    border-radius: 3px;
  }

  .card-body.is-clipped::after {
    content: "";
    position: absolute;
    left: 0;
    right: 0;
    bottom: 0;
    height: 14px;
    background: linear-gradient(to bottom, transparent, var(--card-bg, #ffffff));
    pointer-events: none;
  }

  .stream-card.is-silence .card-body.is-clipped::after {
    background: linear-gradient(to bottom, transparent, #fafaf9);
  }

  /* Height-Responsive Block Tiers (zero overflow/collision on dense clusters) */
  .stream-card.tier-compact .card-inner {
    padding: 3px 9px;
    justify-content: center;
    gap: 1px;
  }

  .stream-card.tier-compact .card-title {
    font-size: 0.78rem;
  }

  .stream-card.tier-compact .card-times {
    font-size: 0.68rem;
  }

  .stream-card.tier-compact .card-body {
    flex: 0 0 auto;
    margin-top: 1px;
    font-size: 0.68rem;
    line-height: 1.25;
    white-space: nowrap;
    overflow: hidden;
    text-overflow: ellipsis;
  }

  .stream-card.tier-line .card-inner {
    padding: 0 9px;
    flex-direction: row;
    align-items: center;
    justify-content: space-between;
    gap: 8px;
  }

  .stream-card.tier-line .card-title {
    font-size: 0.75rem;
  }

  .stream-card.tier-line .card-subord,
  .stream-card.tier-line .kind-tag,
  .stream-card.tier-line .card-body {
    display: none;
  }

  .stream-card.tier-line .card-times {
    font-size: 0.69rem;
    flex-shrink: 0;
  }

  .stream-card.tier-micro .card-inner {
    padding: 0 7px;
    flex-direction: row;
    align-items: center;
    justify-content: space-between;
    gap: 6px;
  }

  .stream-card.tier-micro .card-title {
    font-size: 0.66rem;
    line-height: 1;
  }

  .stream-card.tier-micro .card-subord,
  .stream-card.tier-micro .kind-tag,
  .stream-card.tier-micro .card-body {
    display: none;
  }

  .stream-card.tier-micro .card-times {
    font-size: 0.63rem;
    line-height: 1;
    flex-shrink: 0;
  }

  .stream-card.tier-sliver {
    border-radius: 2px;
    background: var(--card-bg);
    border-width: 1px;
  }

  .stream-card.tier-sliver .card-inner,
  .stream-card.tier-sliver .inner-events {
    display: none;
  }

  /* Selection Alignment Lines + Crosshair */
  .guides-layer {
    position: absolute;
    inset: 0;
    pointer-events: none;
    z-index: 12;
  }

  .guide-band {
    position: absolute;
    left: 0;
    right: 0;
    background: rgba(217, 119, 6, 0.055);
    border-top: 1.5px solid #b45309;
    border-bottom: 1.5px solid #b45309;
  }

  .guide-date-pill {
    position: absolute;
    left: 50%;
    transform: translate(-50%, -50%);
    background: #b45309;
    color: #ffffff;
    font-size: 0.65rem;
    font-weight: 600;
    font-variant-numeric: tabular-nums;
    padding: 1px 6px;
    border-radius: 999px;
    white-space: nowrap;
    box-shadow: 0 1px 3px rgba(0, 0, 0, 0.22);
  }

  .crosshair-line {
    position: absolute;
    left: 0;
    right: 0;
    height: 1px;
    background: rgba(24, 24, 27, 0.45);
    display: none;
  }

  .crosshair-pill {
    position: absolute;
    left: 50%;
    transform: translate(-50%, -50%);
    background: #18181b;
    color: #ffffff;
    font-size: 0.64rem;
    font-weight: 600;
    font-variant-numeric: tabular-nums;
    padding: 1px 6px;
    border-radius: 4px;
    white-space: nowrap;
  }

  /* Secondary Views: All Overlaps Table & Raw Trace Log */
  .table-view {
    display: none;
    background: var(--surface);
    border: 1px solid var(--border-strong);
    border-radius: 10px;
    overflow: hidden;
    box-shadow: var(--shadow-md);
  }

  .table-view.active {
    display: block;
  }

  .table-filterbar {
    padding: 10px 14px;
    background: var(--surface-muted);
    border-bottom: 1px solid var(--border);
    display: flex;
    flex-wrap: wrap;
    align-items: center;
    justify-content: space-between;
    gap: 10px;
  }

  .search-input {
    border: 1px solid var(--border-strong);
    background: var(--surface);
    color: var(--ink);
    border-radius: 6px;
    padding: 5px 10px;
    font-size: 0.82rem;
    font-family: inherit;
    min-width: 240px;
    flex: 1 1 240px;
    max-width: 420px;
  }

  .table-scroll {
    overflow-x: auto;
  }

  .data-table {
    width: 100%;
    border-collapse: collapse;
    font-size: 0.83rem;
    font-variant-numeric: tabular-nums;
  }

  .data-table th {
    background: var(--surface-muted);
    color: var(--ink-muted);
    font-size: 0.71rem;
    font-weight: 700;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    text-align: left;
    padding: 9px 12px;
    border-bottom: 1px solid var(--border-strong);
    white-space: nowrap;
  }

  .data-table td {
    padding: 8px 12px;
    border-bottom: 1px solid var(--border);
    vertical-align: middle;
  }

  .data-table tbody tr {
    cursor: pointer;
    transition: background-color 0.12s ease;
  }

  .data-table tbody tr:hover {
    background: var(--surface-hover);
  }

  .cell-title {
    display: inline-flex;
    align-items: center;
    gap: 7px;
    font-weight: 600;
  }

  .cell-meta {
    display: block;
    font-size: 0.73rem;
    color: var(--ink-faint);
    font-weight: 400;
  }

  .mono-cell {
    font-family: var(--font-mono);
    font-size: 0.76rem;
    white-space: nowrap;
  }

  .dur-bar-wrap {
    display: flex;
    align-items: center;
    gap: 8px;
  }

  .dur-bar {
    width: 66px;
    height: 6px;
    border-radius: 999px;
    background: var(--surface-muted);
    overflow: hidden;
    flex-shrink: 0;
  }

  .dur-bar > i {
    display: block;
    height: 100%;
    background: #b45309;
    border-radius: 999px;
  }

  /* Footnotes */
  .footnotes {
    margin-top: 16px;
    padding: 14px 16px;
    background: var(--surface);
    border: 1px solid var(--border);
    border-radius: 9px;
    font-size: 0.8rem;
    color: var(--ink-muted);
    display: grid;
    grid-template-columns: repeat(auto-fit, minmax(260px, 1fr));
    gap: 8px 20px;
  }

  .footnotes p {
    margin: 0;
  }

  .footnotes strong {
    color: var(--ink);
  }

  .footnotes code {
    font-family: var(--font-mono);
    font-size: 0.86em;
    background: var(--surface-muted);
    padding: 0 4px;
    border-radius: 3px;
  }

  /* Responsive Mobile Adjustments */
  @media (max-width: 700px) {
    :root {
      --axis-w: 58px;
    }

    .page {
      padding: 14px 8px 40px;
    }

    .toolbar {
      padding: 10px 10px;
    }

    .seg-btn {
      font-size: 0.72rem;
      padding: 4px 7px;
    }

    .search-input {
      min-width: 0;
    }

    .inspector {
      padding: 6px 10px;
      gap: 4px 8px;
      min-height: 36px;
    }

    .inspector-main {
      flex: 1 1 200px;
    }

    .inspector-summary {
      font-size: 0.75rem;
      line-height: 1.3;
    }

    .inspector-detail {
      font-size: 0.68rem;
    }

    .nav-btn {
      font-size: 0.7rem;
      padding: 3px 6px;
    }

    .nav-counter {
      font-size: 0.67rem;
      min-width: 38px;
      padding: 0 3px;
    }

    .col-head {
      padding: 7px 8px;
      font-size: 0.67rem;
    }

    .col-sub {
      display: none;
    }

    .stream-card {
      left: 3px;
      right: 3px;
    }

    .point-callout {
      left: 4px;
      right: 4px;
      padding: 0 5px;
    }

    .point-callout.has-preview {
      padding: 3px 5px;
    }

    .point-callout.pt-in-tool {
      max-width: 92%;
      right: 4px;
    }

    .pt-title {
      font-size: 0.67rem;
    }

    .pt-subord {
      display: none;
    }

    .pt-time {
      display: none;
    }

    .pt-preview {
      font-size: 0.61rem;
      -webkit-line-clamp: 1;
    }

    .card-inner {
      padding: 4px 6px;
    }

    .card-title {
      font-size: 0.76rem;
    }

    .card-subord,
    .kind-tag {
      display: none;
    }

    .card-body {
      font-size: 0.66rem;
      line-height: 1.26;
      margin-top: 2px;
    }

    .stream-card.has-chunk-marks .card-body {
      padding-right: 96px;
    }

    .card-body.mono-body {
      font-size: 0.62rem;
    }

    .stream-card.tier-compact .card-body {
      font-size: 0.61rem;
      line-height: 1.2;
    }

    .card-times {
      font-size: 0.65rem;
      white-space: normal;
      line-height: 1.25;
    }

    .stream-card.tier-line .card-inner {
      padding: 0 5px;
      gap: 4px;
    }

    .stream-card.tier-line .card-title {
      font-size: 0.69rem;
    }

    .stream-card.tier-line .card-times {
      font-size: 0.6rem;
      white-space: nowrap;
    }

    .stream-card.tier-line .t-range,
    .stream-card.tier-micro .t-range {
      display: none;
    }

    .stream-card.tier-micro .card-inner {
      padding: 0 4px;
    }

    .stream-card.tier-micro .card-title {
      font-size: 0.6rem;
    }

    .stream-card.tier-micro .card-times {
      font-size: 0.57rem;
      white-space: nowrap;
    }

    .inner-tick-text {
      font-size: 0.63rem;
      line-height: 1.25;
    }

    .axis-label {
      font-size: 0.61rem;
      padding: 0 2px;
    }

    .axis-label.major {
      font-size: 0.65rem;
    }

    .axis-wall {
      display: none;
    }
  }

  @media print {
    body {
      background: #ffffff;
    }

    .page {
      max-width: none;
      padding: 0;
    }

    .toolbar, .inspector {
      display: none !important;
    }

    .timeline-frame {
      box-shadow: none;
    }

    .stream-card {
      -webkit-print-color-adjust: exact;
      print-color-adjust: exact;
    }
  }
</style>
</head>
<body>
<div class="page">
  <header class="hero">
    <div>
      <h1 class="hero-title" id="heroTitle">agy ACP Stream &amp; Telegram Message Timeline</h1>
      <p class="hero-sub" id="heroSub">Loading trace metadata…</p>
    </div>
    <div class="hero-stats" id="heroStats"></div>
  </header>

  <section class="toolbar" aria-label="Timeline controls and legend">
    <div class="controls-row">
      <div class="control-group">
        <span class="control-label">View</span>
        <div class="seg-group" role="group" aria-label="View mode">
          <button type="button" class="seg-btn active" data-view="timeline">Scaled Timeline Table</button>
          <button type="button" class="seg-btn" data-view="overlaps">All Overlaps Table</button>
          <button type="button" class="seg-btn" data-view="rawlog" id="rawLogTabBtn">Raw Trace Log</button>
        </div>

        <span class="control-label" style="margin-left:4px;">Order</span>
        <div class="seg-group" role="group" aria-label="Chronological order">
          <button type="button" class="seg-btn active" data-order="asc">Start → End</button>
          <button type="button" class="seg-btn" data-order="desc">End → Start</button>
        </div>
      </div>

      <div class="control-group" id="timelineOnlyControls">
        <span class="control-label">agy</span>
        <div class="seg-group" role="group" aria-label="agy stream granularity">
          <button type="button" class="seg-btn active" data-gran="raw">Raw Stream</button>
          <button type="button" class="seg-btn" data-gran="compact">Compact Chunks</button>
        </div>

        <span class="control-label" style="margin-left:4px;">Scale</span>
        <div class="seg-group" role="group" aria-label="Vertical scale presets">
          <button type="button" class="seg-btn" data-scale="16">Overview</button>
          <button type="button" class="seg-btn" data-scale="32">Balanced</button>
          <button type="button" class="seg-btn" data-scale="80">Detailed</button>
          <button type="button" class="seg-btn" data-scale="220">Sub-sec</button>
        </div>
        <label class="slider-wrap" title="Pixels per second">
          <input type="range" id="scaleSlider" min="8" max="300" step="2" value="32">
          <span id="scaleReadout">32 px/s</span>
        </label>
      </div>
    </div>

    <div class="jump-row" id="jumpRow"></div>

    <div class="legend-row">
      <div class="legend-side" id="leftLegend">
        <span class="legend-title">agy ACP Stream:</span>
        <span class="legend-item"><i class="swatch" style="background:var(--c-cmd)"></i>tool_call / setup (durational)</span>
        <span class="legend-item"><i class="swatch" style="background:var(--c-plan)"></i>plan / steps tool</span>
        <span class="legend-item"><i class="swatch point-bar"></i>● point / ▬ short tool (&lt;1s)</span>
        <span class="legend-item"><i class="swatch dashed"></i>(no agy events)</span>
      </div>
      <div class="legend-side" id="rightLegend">
        <span class="legend-title">Telegram:</span>
        <span class="legend-item"><i class="swatch" style="background:var(--c-tg-user)"></i>User prompt</span>
        <span class="legend-item"><i class="swatch" style="background:var(--c-tg-init)"></i>status_sent</span>
        <span class="legend-item"><i class="swatch" style="background:var(--c-tg-apply)"></i>Edit (coalesced)</span>
        <span class="legend-item"><i class="swatch" style="background:var(--c-tg-throttle)"></i>Edit (throttled)</span>
        <span class="legend-item"><i class="swatch" style="background:var(--c-tg-phase)"></i>Plan / Steps / Writing</span>
        <span class="legend-item"><i class="swatch" style="background:var(--c-tg-final)"></i>final_send</span>
      </div>
    </div>
  </section>

  <div id="timelineSection">
    <div class="sticky-dock">
      <div class="inspector" id="inspector">
        <div class="event-nav" id="eventNav" role="group" aria-label="Jump to previous or next event">
          <button type="button" class="nav-btn" id="prevEventBtn" title="Previous event (p or [)">▲ Prev</button>
          <span class="nav-counter" id="navCounter">—</span>
          <button type="button" class="nav-btn" id="nextEventBtn" title="Next event (n or ])">Next ▼</button>
        </div>
        <div class="inspector-main">
          <span class="inspector-badge" id="inspectorBadge">Explore</span>
          <span class="inspector-summary" id="inspectorSummary">
            Hover any agy interval or Telegram message state to inspect exact partial overlaps; click to lock.
          </span>
        </div>
        <div class="inspector-overlaps" id="inspectorOverlaps"></div>
        <button type="button" class="clear-lock-btn" id="clearLockBtn" style="display:none;">Clear lock (Esc)</button>
        <div class="inspector-detail" id="inspectorDetail" style="display:none;"></div>
      </div>

      <div class="col-headers">
        <div class="col-head">
          <span id="leftColTitle">agy ACP Stream</span>
          <span class="col-sub" id="leftColSub"></span>
        </div>
        <div class="col-head axis">Elapsed</div>
        <div class="col-head">
          <span>Telegram Message</span>
          <span class="col-sub" id="rightColSub"></span>
        </div>
      </div>
    </div>

    <div class="timeline-frame">
      <div class="timeline-stage" id="timelineStage">
        <div class="gridlines-layer" id="gridlinesLayer"></div>
        <div class="lane lane-left" id="laneLeft"></div>
        <div class="axis-lane" id="axisLane"></div>
        <div class="lane lane-right" id="laneRight"></div>
        <div class="guides-layer" id="guidesLayer">
          <div class="crosshair-line" id="crosshairLine">
            <span class="crosshair-pill" id="crosshairPill"></span>
          </div>
        </div>
      </div>
    </div>
  </div>

  <section class="table-view" id="overlapsSection" aria-label="All partial overlaps table">
    <div class="table-scroll">
      <table class="data-table">
        <thead>
          <tr>
            <th>#</th>
            <th>Elapsed Overlap</th>
            <th>Duration</th>
            <th id="overlapsLeftTh">agy ACP Stream Span</th>
            <th>Telegram Message State</th>
          </tr>
        </thead>
        <tbody id="overlapsTbody"></tbody>
      </table>
    </div>
  </section>

  <section class="table-view" id="rawLogSection" aria-label="Raw trace log table">
    <div class="table-filterbar">
      <input type="search" class="search-input" id="rawFilterInput" placeholder="Filter trace events…">
      <div class="seg-group" role="group" aria-label="Filter by source">
        <button type="button" class="seg-btn active" data-srcfilter="all" id="srcFilterAllBtn">All</button>
        <button type="button" class="seg-btn" data-srcfilter="acp" id="srcFilterAcpBtn">acp</button>
        <button type="button" class="seg-btn" data-srcfilter="cli" id="srcFilterCliBtn">cli</button>
        <button type="button" class="seg-btn" data-srcfilter="status" id="srcFilterStatusBtn">status</button>
        <button type="button" class="seg-btn" data-srcfilter="bridge" id="srcFilterBridgeBtn">bridge</button>
      </div>
    </div>
    <div class="table-scroll">
      <table class="data-table">
        <thead>
          <tr>
            <th>Line</th>
            <th>Elapsed</th>
            <th>Wall Time</th>
            <th>Source</th>
            <th>Event</th>
            <th>Details / Preview</th>
          </tr>
        </thead>
        <tbody id="rawLogTbody"></tbody>
      </table>
    </div>
  </section>

  <footer class="footnotes" id="footnotesEl"></footer>
</div>

<script>
(() => {
  "use strict";

  const RAW_EVENTS = __RAW_EVENTS_JSON__;
  const META = __META_JSON__;

  const CATEGORY_META = {
    setup:       { color: "var(--c-setup)",       bg: "var(--c-setup-bg)" },
    thought:     { color: "var(--c-thought)",     bg: "var(--c-thought-bg)" },
    usage:       { color: "var(--c-usage)",       bg: "var(--c-usage-bg)" },
    search:      { color: "var(--c-search)",      bg: "var(--c-search-bg)" },
    read:        { color: "var(--c-read)",        bg: "var(--c-read-bg)" },
    write:       { color: "var(--c-write)",       bg: "var(--c-write-bg)" },
    cmd:         { color: "var(--c-cmd)",         bg: "var(--c-cmd-bg)" },
    plan:        { color: "var(--c-plan)",        bg: "var(--c-plan-bg)" },
    response:    { color: "var(--c-response)",    bg: "var(--c-response-bg)" },
    silence:     { color: "var(--c-silence)",     bg: "var(--c-silence-bg)" },
    tg_user:     { color: "var(--c-tg-user)",     bg: "var(--c-tg-user-bg)" },
    tg_init:     { color: "var(--c-tg-init)",     bg: "var(--c-tg-init-bg)" },
    tg_apply:    { color: "var(--c-tg-apply)",    bg: "var(--c-tg-apply-bg)" },
    tg_throttle: { color: "var(--c-tg-throttle)", bg: "var(--c-tg-throttle-bg)" },
    tg_phase:    { color: "var(--c-tg-phase)",    bg: "var(--c-tg-phase-bg)" },
    tg_final:    { color: "var(--c-tg-final)",    bg: "var(--c-tg-final-bg)" }
  };

  const PAD_TOP = 18;
  const PAD_BOTTOM = 22;

  function parseTzOffsetMs(ts) {
    if (String(ts).endsWith("Z")) return 0;
    const m = String(ts).match(/([+-])(\d{2}):(\d{2})$/);
    if (!m) return 0;
    const sign = m[1] === "-" ? -1 : 1;
    return sign * (Number(m[2]) * 60 + Number(m[3])) * 60 * 1000;
  }

  const t0Mono = RAW_EVENTS[0].mono;
  const startWallMs = Date.parse(RAW_EVENTS[0].ts);
  const tzOffsetMs = parseTzOffsetMs(RAW_EVENTS[0].ts);
  const EVENTS = RAW_EVENTS.map((ev, idx) => ({
    ...ev,
    idx,
    lineNo: ev.line_no || (__START_LINE__ + idx),
    tMs: (ev.mono - t0Mono) * 1000
  }));
  const TOTAL_MS = Math.max(1, EVENTS[EVENTS.length - 1].tMs);
  const ACP_COUNT = EVENTS.filter(e => e.src === "acp").length;
  const CLI_COUNT = EVENTS.filter(e => e.src === "cli").length;
  const AGY_COUNT = ACP_COUNT + CLI_COUNT;
  const IS_CLI = CLI_COUNT > 0 && ACP_COUNT === 0;
  const STREAM_KIND = IS_CLI ? "CLI" : (CLI_COUNT > 0 ? "ACP/CLI" : "ACP");
  const STATUS_COUNT = EVENTS.filter(e => e.src === "status").length;
  const BRIDGE_COUNT = EVENTS.filter(e => e.src === "bridge").length;

  function fmtElapsed(ms, prec = 2) {
    const clamped = Math.max(0, ms);
    const totalSec = clamped / 1000;
    const m = Math.floor(totalSec / 60);
    const s = totalSec - m * 60;
    const sFixed = s.toFixed(prec);
    const sPad = s < 10 ? `0${sFixed}` : sFixed;
    return `+${m}:${sPad}`;
  }

  function fmtElapsedShort(ms) {
    const totalSec = Math.max(0, ms) / 1000;
    if (totalSec < 60) {
      return totalSec < 10 ? `+${totalSec.toFixed(2)}s` : `+${totalSec.toFixed(1)}s`;
    }
    const m = Math.floor(totalSec / 60);
    const s = Math.floor(totalSec % 60);
    return `+${m}:${String(s).padStart(2, "0")}`;
  }

  function fmtCardTime(ms, durMs) {
    if (state.pxPerSec >= 100 || durMs < 1000) {
      return fmtElapsed(ms, 2);
    }
    if (state.pxPerSec >= 40 || ms < 60000) {
      return fmtElapsedShort(ms);
    }
    const m = Math.floor(ms / 60000);
    const s = Math.floor((ms / 1000) % 60);
    return `+${m}:${String(s).padStart(2, "0")}`;
  }

  function fmtDurMs(ms) {
    if (ms < 1000) return `${ms.toFixed(0)} ms`;
    if (ms < 60000) return `${(ms / 1000).toFixed(ms < 10000 ? 2 : 1)} s`;
    const m = Math.floor(ms / 60000);
    const s = ((ms % 60000) / 1000).toFixed(1);
    return `${m}m ${s}s`;
  }

  function fmtWallClock(offsetMs, includeMs = true) {
    const dt = new Date(startWallMs + Math.round(offsetMs) + tzOffsetMs);
    const hh = String(dt.getUTCHours()).padStart(2, "0");
    const mm = String(dt.getUTCMinutes()).padStart(2, "0");
    const ss = String(dt.getUTCSeconds()).padStart(2, "0");
    if (!includeMs) return `${hh}:${mm}:${ss}`;
    const mmm = String(dt.getUTCMilliseconds()).padStart(3, "0");
    return `${hh}:${mm}:${ss}.${mmm}`;
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, "&amp;")
      .replace(/</g, "&lt;")
      .replace(/>/g, "&gt;")
      .replace(/"/g, "&quot;");
  }

  function renderMiniMarkdown(str) {
    let safe = escapeHtml(str);
    const codeStash = [];
    safe = safe.replace(/`([^`\n]+)`/g, (_, body) => {
      const idx = codeStash.length;
      codeStash.push(`<code>${body}</code>`);
      return `\x00TC${idx}\x00`;
    });
    safe = safe.replace(/\*\*([^\n]+?)\*\*/g, "<strong>$1</strong>");
    return safe.replace(/\x00TC(\d+)\x00/g, (_, idx) => codeStash[Number(idx)]);
  }

  function toolCategory(name) {
    if (name === "search_web" || name === "read_url_content" || name.startsWith("browser_")) return "search";
    if (name === "read_file" || name === "view_file" || name === "list_dir" || name === "find_by_name" || name === "grep_search") return "read";
    if (name === "write_file" || name === "edit_file" || name === "replace_file_content" || name === "multi_replace_file_content") return "write";
    if (name === "run_command") return "cmd";
    return "plan";
  }

  function isMonoTool(name) {
    return ["run_command", "read_file", "view_file", "write_file", "edit_file", "replace_file_content", "multi_replace_file_content", "list_dir", "grep_search"].includes(name);
  }

  function describeAgyPointEvent(ev) {
    if (ev.event === "prompt_dispatch") {
      return {
        cat: "setup",
        tag: `L${ev.lineNo}`,
        title: "prompt_dispatch",
        subord: ev.prompt_len !== undefined ? `${ev.prompt_len} ch` : "",
        bodyText: `prompt_len=${ev.prompt_len ?? "?"}, thinking_status=${JSON.stringify(ev.thinking_status || "")}`,
        mono: true,
        rich: false
      };
    }
    if (ev.update_kind === "agent_thought_chunk") {
      return {
        cat: "thought",
        tag: `stream_update · L${ev.lineNo}`,
        title: "agent_thought_chunk",
        subord: `${ev.chars} ch`,
        bodyText: ev.full_text || ev.preview || "",
        mono: false,
        rich: false
      };
    }
    if (ev.update_kind === "usage_update") {
      const usedK = ev.used !== undefined ? `${Math.round(ev.used / 1000)}k` : "?";
      const sizeK = ev.size !== undefined ? `${Math.round(ev.size / 1000)}k` : "?";
      return {
        cat: "usage",
        tag: `stream_update · L${ev.lineNo}`,
        title: "usage_update",
        subord: `${usedK} / ${sizeK} tok`,
        bodyText: ev.used !== undefined && ev.size !== undefined
          ? `used=${ev.used.toLocaleString()} / size=${ev.size.toLocaleString()} tokens`
          : JSON.stringify(ev),
        mono: true,
        rich: false
      };
    }
    if (ev.update_kind === "agent_message_chunk") {
      return {
        cat: "response",
        tag: `stream_update · L${ev.lineNo}`,
        title: `agent_message_chunk #${ev.chunk_idx ?? "?"}`,
        subord: `${ev.chars} ch`,
        bodyText: ev.full_text || ev.preview || "",
        mono: false,
        rich: true
      };
    }
    if (ev.update_kind) {
      return {
        cat: "setup",
        tag: `stream_update · L${ev.lineNo}`,
        title: `stream_update: ${ev.update_kind}`,
        subord: "",
        bodyText: `sessionUpdate="${ev.update_kind}" received on wire.`,
        mono: true,
        rich: false
      };
    }
    if (ev.event === "mid_turn_flush") {
      return {
        cat: "response",
        tag: `L${ev.lineNo}`,
        title: "mid_turn_flush",
        subord: `${ev.chars} ch (${ev.reason || ""})`,
        bodyText: ev.full_text || ev.preview || "",
        mono: false,
        rich: true
      };
    }
    if (ev.event === "prompt_done") {
      const costTxt = ev.cost_usd !== undefined && ev.cost_usd !== null
        ? `, cost=$${Number(ev.cost_usd).toFixed(4)}`
        : "";
      return {
        cat: "setup",
        tag: `L${ev.lineNo}`,
        title: "prompt_done",
        subord: ev.stop_reason || ev.status || "",
        bodyText: `stop_reason=${ev.stop_reason}, status=${ev.status}, final_len=${ev.final_len}, total_tokens=${ev.total_tokens !== undefined ? ev.total_tokens.toLocaleString() : "?"}${costTxt}`,
        mono: true,
        rich: false
      };
    }
    if (ev.event === "cli_step_update") {
      if (ev.step_type === "agent_response" && ev.chars > 0) {
        return {
          cat: "response",
          tag: `cli_step_update · L${ev.lineNo}`,
          title: `agent_response delta #${ev.chunk_idx ?? "?"}${ev.state === "DONE" ? " (DONE)" : ""}`,
          subord: `${ev.chars} ch`,
          bodyText: ev.full_text || `${ev.chars} ch text_delta`,
          mono: false,
          rich: true
        };
      }
      if (ev.step_type === "agent_response") {
        if (ev.thought_chars) {
          return {
            cat: "thought",
            tag: `cli_step_update · L${ev.lineNo}`,
            title: "agent_response · thought",
            subord: `${Number(ev.thought_chars).toLocaleString()} ch`,
            bodyText: ev.full_text || "",
            mono: false,
            rich: false
          };
        }
        return {
          cat: "setup",
          tag: `cli_step_update · L${ev.lineNo}`,
          title: "agent_response (step done)",
          subord: "no text",
          bodyText: `step_type=agent_response, state=${ev.state || "DONE"} (no text; preceded tool call)`,
          mono: true,
          rich: false
        };
      }
      if (ev.step_type === "tool") {
        const tname = ev.tool || "?";
        const detailPart = ev.tool_detail ? ` · ${ev.tool_detail}` : "";
        return {
          cat: toolCategory(tname),
          tag: `cli_step_update · L${ev.lineNo}`,
          title: `tool: ${tname}${detailPart} (${ev.state || "DONE"})`,
          subord: ev.state || "",
          bodyText: ev.full_text || tname,
          mono: isMonoTool(tname),
          rich: false
        };
      }
      const st = ev.step_type || "cli_step_update";
      return {
        cat: st === "subagent" ? "plan" : "setup",
        tag: `cli_step_update · L${ev.lineNo}`,
        title: st,
        subord: ev.state || "",
        bodyText: ev.full_text || `step_type=${st}, state=${ev.state || ""}`,
        mono: st !== "user_input",
        rich: false
      };
    }
    if (ev.event === "cli_result") {
      const durTxt = ev.duration_seconds !== undefined && ev.duration_seconds !== null
        ? `, duration=${Number(ev.duration_seconds).toFixed(2)}s`
        : "";
      const tokTxt = ev.total_tokens !== undefined && ev.total_tokens !== null
        ? Number(ev.total_tokens).toLocaleString()
        : "?";
      const costTxt = ev.cost_usd !== undefined && ev.cost_usd !== null
        ? `, cost=$${Number(ev.cost_usd).toFixed(4)}`
        : "";
      const errTxt = ev.error ? `, error=${ev.error}` : "";
      return {
        cat: "setup",
        tag: `L${ev.lineNo}`,
        title: "cli_result",
        subord: ev.status || "",
        bodyText: `status=${ev.status || "?"}${durTxt}, final_len=${ev.final_len ?? "?"}, total_tokens=${tokTxt}${costTxt}${errTxt}`,
        mono: true,
        rich: false
      };
    }
    return {
      cat: "setup",
      tag: `L${ev.lineNo}`,
      title: ev.event,
      subord: "",
      bodyText: JSON.stringify(ev),
      mono: true,
      rich: false
    };
  }

  // Build Left Column Model:
  // 1) durationalSpans: strictly matched start->end intervals (acp_start, session_setup, tool_call, cli_start, cli tool) + uniform (no agy events) silence gaps summing exactly to TOTAL_MS.
  // 2) pointEvents: all instantaneous wire events pinned to exact yForMs(tMs) without stretching over silence.
  function buildLeftModel() {
    const rawAgy = EVENTS.filter(e =>
      (e.src === "acp" || e.src === "cli") &&
      e.event !== "prompt_rpc_returned" &&
      e.event !== "mid_turn_idle_armed" &&
      e.event !== "mid_turn_idle_fired"
    );

    const DURATIONAL_BOUNDARIES = new Set([
      "acp_start_begin",
      "acp_start_ready",
      "session_setup_begin",
      "session_setup_ready",
      "cli_start",
      "cli_init"
    ]);
    const hasCliInit = rawAgy.some(e => e.event === "cli_init");
    const isDurationalTool = e =>
      e.update_kind === "tool_call" ||
      e.update_kind === "tool_call_update" ||
      (e.event === "cli_step_update" && e.step_type === "tool" && (e.cli_tool_phase === "start" || e.cli_tool_phase === "end"));
    const isDurationalOnly = e => DURATIONAL_BOUNDARIES.has(e.event) || isDurationalTool(e);

    const durEvents = rawAgy.filter(
      e => isDurationalOnly(e) || (!hasCliInit && e.event === "cli_result")
    );
    const ptEvents = rawAgy.filter(
      e => !isDurationalOnly(e)
    );

    // 1. Build point events (Raw & Compact)
    const rawPoints = ptEvents.map((ev, idx) => {
      let updateKind = ev.update_kind || "";
      if (!updateKind && ev.event === "cli_step_update" && ev.step_type === "agent_response" && ev.chars > 0) {
        updateKind = "agent_response_delta";
      }
      return {
        id: `pt-r-${idx}`,
        side: "left",
        isLeftPoint: true,
        tMs: ev.tMs,
        startMs: ev.tMs,
        endMs: ev.tMs,
        lineNo: ev.lineNo,
        rawEvent: ev.event,
        updateKind,
        innerMarks: [],
        ...describeAgyPointEvent(ev)
      };
    });

    // 2. Partition [0, TOTAL_MS] using strictly durational boundaries
    const rawSpans = [];
    const buckets = [];
    for (const ev of durEvents) {
      if (buckets.length === 0 || ev.tMs - buckets[buckets.length - 1].tMs > 1e-6) {
        buckets.push({ tMs: ev.tMs, evs: [ev] });
      } else {
        buckets[buckets.length - 1].evs.push(ev);
      }
    }

    if (buckets.length === 0 || buckets[0].tMs > 1e-6) {
      rawSpans.push({
        side: "left",
        startMs: 0,
        endMs: buckets.length ? buckets[0].tMs : TOTAL_MS,
        cat: "silence",
        tag: "Silence",
        title: "(no agy events)",
        subord: "",
        bodyText: "",
        mono: false,
        rich: false,
        isSilence: true,
        innerMarks: []
      });
    }

    const openTools = new Map();
    let toolNum = 0;
    let inAcpStart = false;
    let acpStartEv = null;
    let inSessionSetup = false;
    let sessionSetupEv = null;
    let inCliStart = false;
    let cliStartEv = null;

    for (let bi = 0; bi < buckets.length; bi += 1) {
      const bucket = buckets[bi];
      const nextMs = bi + 1 < buckets.length ? buckets[bi + 1].tMs : TOTAL_MS;
      for (const ev of bucket.evs) {
        if (ev.event === "acp_start_begin") {
          inAcpStart = true;
          acpStartEv = ev;
        } else if (ev.event === "acp_start_ready") {
          inAcpStart = false;
        } else if (ev.event === "session_setup_begin") {
          inSessionSetup = true;
          sessionSetupEv = ev;
        } else if (ev.event === "session_setup_ready") {
          inSessionSetup = false;
        } else if (ev.event === "cli_start") {
          inCliStart = true;
          cliStartEv = ev;
        } else if (ev.event === "cli_init") {
          inCliStart = false;
        } else if (ev.event === "cli_result") {
          inCliStart = false;
          openTools.clear();
        } else if (ev.update_kind === "tool_call") {
          toolNum += 1;
          openTools.set(ev.tool_id, { ev, toolNum, isCli: false });
        } else if (ev.update_kind === "tool_call_update") {
          openTools.delete(ev.tool_id);
        } else if (ev.event === "cli_step_update" && ev.step_type === "tool") {
          if (ev.cli_tool_phase === "start") {
            toolNum += 1;
            openTools.set(ev.tool_id, { ev, toolNum, isCli: true });
          } else if (ev.cli_tool_phase === "end") {
            openTools.delete(ev.tool_id);
          }
        }
      }

      if (nextMs <= bucket.tMs + 1e-6) continue;

      if (openTools.size > 0) {
        const activeList = Array.from(openTools.values());
        const names = activeList.map(x => x.ev.tool);
        const lead = activeList[0];
        const prefix = lead.isCli ? "tool: " : "tool_call: ";
        const detailSuffix = (activeList.length === 1 && lead.ev.tool_detail)
          ? ` · ${lead.ev.tool_detail}`
          : "";
        rawSpans.push({
          side: "left",
          startMs: bucket.tMs,
          endMs: nextMs,
          lineNo: lead.ev.lineNo || 0,
          cat: toolCategory(lead.ev.tool),
          tag: activeList.length === 1 ? `Tool #${lead.toolNum} · L${lead.ev.lineNo}` : `${activeList.length} Active Tools`,
          title: activeList.length === 1 ? `${prefix}${lead.ev.tool}${detailSuffix}` : `${prefix}${names.join(" + ")}`,
          subord: activeList.length === 1 ? (lead.ev.status || lead.ev.state || "in_progress") : `${activeList.length} parallel`,
          bodyText: activeList.map(x => x.ev.full_text || `${x.ev.tool} (${x.ev.tool_id})`).join("\n\n---\n\n"),
          mono: activeList.every(x => isMonoTool(x.ev.tool)),
          rich: activeList.some(x => x.ev.tool === "exit_plan_mode" || x.ev.tool === "update_steps"),
          isSilence: false,
          innerMarks: []
        });
      } else if (inAcpStart && acpStartEv) {
        rawSpans.push({
          side: "left",
          startMs: bucket.tMs,
          endMs: nextMs,
          lineNo: acpStartEv.lineNo || 0,
          cat: "setup",
          tag: `L${acpStartEv.lineNo}`,
          title: "acp_start",
          subord: "spawning process",
          bodyText: "Spawning `agy acp` subprocess...",
          mono: false,
          rich: false,
          isSilence: false,
          innerMarks: []
        });
      } else if (inSessionSetup && sessionSetupEv) {
        rawSpans.push({
          side: "left",
          startMs: bucket.tMs,
          endMs: nextMs,
          lineNo: sessionSetupEv.lineNo || 0,
          cat: "setup",
          tag: `L${sessionSetupEv.lineNo}`,
          title: "session_setup",
          subord: sessionSetupEv.cold_start ? "cold_start" : "warm",
          bodyText: `desired_model=${sessionSetupEv.desired_model || "default"}, cold_start=${Boolean(sessionSetupEv.cold_start)}`,
          mono: true,
          rich: false,
          isSilence: false,
          innerMarks: []
        });
      } else if (inCliStart && cliStartEv) {
        rawSpans.push({
          side: "left",
          startMs: bucket.tMs,
          endMs: nextMs,
          lineNo: cliStartEv.lineNo || 0,
          cat: "setup",
          tag: `L${cliStartEv.lineNo}`,
          title: "cli_start",
          subord: cliStartEv.sid ? "resuming CLI" : "spawning CLI",
          bodyText: `prompt_len=${cliStartEv.prompt_len ?? "?"}${cliStartEv.sid ? `, sid=${cliStartEv.sid}` : ""}`,
          mono: true,
          rich: false,
          isSilence: false,
          innerMarks: []
        });
      } else {
        rawSpans.push({
          side: "left",
          startMs: bucket.tMs,
          endMs: nextMs,
          cat: "silence",
          tag: "Silence",
          title: "(no agy events)",
          subord: "",
          bodyText: "",
          mono: false,
          rich: false,
          isSilence: true,
          innerMarks: []
        });
      }
    }

    // Coalesce any adjacent silence segments and annotate with neutral wire-event summary
    const spans = [];
    for (const sp of rawSpans) {
      if (sp.isSilence && spans.length > 0 && spans[spans.length - 1].isSilence) {
        spans[spans.length - 1].endMs = sp.endMs;
      } else {
        spans.push({ ...sp, id: `agy-${spans.length}` });
      }
    }

    for (const sp of spans) {
      if (!sp.isSilence) continue;
      const ptsInside = rawPoints.filter(p => p.tMs >= sp.startMs - 1e-6 && p.tMs <= sp.endMs + 1e-6);
      sp.subord = ptsInside.length ? `${ptsInside.length} point event${ptsInside.length > 1 ? "s" : ""}` : "0 events";
      sp.bodyText = ptsInside.length
        ? `No active tool or setup running; ${ptsInside.length} instantaneous ${STREAM_KIND} point event(s) emitted:\n` +
          ptsInside.map(p => `• ${fmtElapsed(p.tMs, 3)} ${p.title}${p.subord ? ` (${p.subord})` : ""}`).join("\n")
        : `Zero ${STREAM_KIND} events emitted and no active tool during this interval.`;
    }

    // Build compact points: merge consecutive agent_thought_chunk, agent_message_chunk, or agent_response_delta runs if no durational span sits between them
    const hasDurationalBetween = (tA, tB) =>
      spans.some(s => !s.isSilence && s.startMs > tA + 1e-6 && s.startMs < tB - 1e-6);

    const compactPoints = [];
    let pi = 0;
    while (pi < rawPoints.length) {
      const cur = rawPoints[pi];
      if (
        cur.updateKind === "agent_thought_chunk" ||
        cur.updateKind === "agent_message_chunk" ||
        cur.updateKind === "agent_response_delta"
      ) {
        let pj = pi + 1;
        while (
          pj < rawPoints.length &&
          rawPoints[pj].updateKind === cur.updateKind &&
          !hasDurationalBetween(rawPoints[pj - 1].tMs, rawPoints[pj].tMs)
        ) {
          pj += 1;
        }
        if (pj - pi > 1) {
          const grp = rawPoints.slice(pi, pj);
          const totalChars = grp.reduce((acc, g) => acc + (Number(String(g.subord).match(/\d+/)?.[0] || 0)), 0);
          const isMsgKind = cur.updateKind === "agent_message_chunk" || cur.updateKind === "agent_response_delta";
          const joinedBody = isMsgKind
            ? grp.map(g => g.bodyText).join("")
            : grp.map(g => g.bodyText).join("\n\n");
          const displayChars = isMsgKind && joinedBody ? joinedBody.length : totalChars;
          const compactTitle = cur.updateKind === "agent_response_delta"
            ? `agent_response (${grp.length} deltas)`
            : `${cur.updateKind} ×${grp.length}`;
          compactPoints.push({
            id: `pt-c-${compactPoints.length}`,
            side: "left",
            isLeftPoint: true,
            tMs: grp[0].tMs,
            startMs: grp[0].tMs,
            endMs: grp[0].tMs,
            clusterEndMs: grp[grp.length - 1].tMs,
            lineNo: grp[0].lineNo || 0,
            cat: cur.cat,
            tag: `${grp.length} chunks`,
            title: compactTitle,
            subord: `${displayChars.toLocaleString()} ch`,
            bodyText: joinedBody,
            mono: false,
            rich: cur.rich,
            innerMarks: []
          });
          pi = pj;
          continue;
        }
      }
      compactPoints.push({ ...cur, id: `pt-c-${compactPoints.length}` });
      pi += 1;
    }

    return { spans, rawPoints, compactPoints };
  }

  function compactActionLabel(bodyText, coalescedCount) {
    const lines = String(bodyText || "").split("\n").map(s => s.trim()).filter(Boolean);
    let last = lines.length ? lines[lines.length - 1] : "Status Update";
    last = last.replace(/^⏳\s*/, "").replace(/^(?:→|↳)\s*/, "").trim();
    if (last.length > 42) {
      last = `${last.slice(0, 41).trimEnd()}…`;
    }
    return coalescedCount > 1 ? `Coalesced ×${coalescedCount}: ${last}` : last;
  }

  // Build Right Column (Telegram Visible Message States)
  function buildRightTelegram() {
    const tgMarks = EVENTS.filter(e =>
      e.event === "user_message_received" ||
      e.event === "status_sent" ||
      e.event === "status_edited" ||
      e.event === "mid_turn_send" ||
      e.event === "status_reset_below_mid_turn" ||
      e.event === "final_send"
    );

    const spans = [];
    let prevChars = 0;
    let editNum = 0;

    for (let i = 0; i < tgMarks.length; i += 1) {
      const ev = tgMarks[i];
      const endMs = i + 1 < tgMarks.length ? tgMarks[i + 1].tMs : TOTAL_MS;
      const dedupDuring = EVENTS.filter(e =>
        e.tMs > ev.tMs &&
        e.tMs < endMs &&
        e.event === "status_progress" &&
        e.action === "dedup"
      ).length;

      let cat = "tg_apply";
      let tag = "";
      let title = "";
      let subord = "";
      const bodyText = ev.full_text || ev.text || ev.preview || "";
      let rich = true;

      if (ev.event === "user_message_received") {
        cat = "tg_user";
        tag = `User #${ev.msg_id ?? "?"}`;
        title = "user_message_received";
        subord = `${ev.chars} ch`;
        rich = false;
      } else if (ev.event === "status_sent") {
        cat = "tg_init";
        const rtt = ev.lag_ms !== undefined ? ` · ${ev.lag_ms}ms` : "";
        tag = `status_sent #${ev.msg_id ?? "?"}${rtt}`;
        title = ev.reason === "reanchor"
          ? `status_sent #${ev.msg_id} (reanchor)`
          : `status_sent #${ev.msg_id}`;
        subord = `${ev.chars} ch${dedupDuring ? ` · ${dedupDuring} dedup` : ""}`;
        prevChars = ev.chars || 0;
      } else if (ev.event === "status_reset_below_mid_turn") {
        cat = "tg_init";
        tag = `status_reset #${ev.new_msg_id ?? "?"}`;
        title = `status_reset → #${ev.new_msg_id ?? "?"}`;
        subord = `${bodyText.length} ch`;
        prevChars = bodyText.length;
      } else if (ev.event === "status_edited") {
        editNum += 1;
        const ch = ev.chars || 0;
        const delta = ch - prevChars;
        const deltaStr = delta >= 0 ? `+${delta}` : `${delta}`;
        prevChars = ch;

        const cCount = ev.coalesced_count || 1;
        const firstLag = ev.first_queued_lag_ms !== undefined ? ev.first_queued_lag_ms : (ev.lag_ms || 0);
        const deliveryShort = ev.is_throttled
          ? `Throttle · ${cCount} coalesced · ${firstLag}ms`
          : `Coalesced · ${ev.lag_ms || 0}ms`;
        cat = ev.is_throttled ? "tg_throttle" : "tg_apply";

        let actionLabel;
        if (bodyText.includes("Plan ready")) {
          cat = "tg_phase";
          actionLabel = "📋 Plan Ready";
        } else if (bodyText.includes("Writing response")) {
          cat = "tg_phase";
          actionLabel = "✍️ Writing Response...";
        } else if (bodyText.includes("Steps (")) {
          cat = "tg_phase";
          const m = bodyText.match(/Steps \([^)]+\)/);
          actionLabel = `📋 ${m ? m[0] : compactActionLabel(bodyText, cCount)}`;
        } else {
          actionLabel = compactActionLabel(bodyText, cCount);
        }

        tag = `Edit #${editNum} · ${deliveryShort}`;
        title = `Edit #${editNum}: ${actionLabel}`;
        subord = `${ch} ch (${deltaStr})${dedupDuring ? ` · ${dedupDuring} dedup` : ""}`;
      } else if (ev.event === "mid_turn_send") {
        cat = "tg_phase";
        const ids = Array.isArray(ev.msg_ids) ? ev.msg_ids.map(id => `#${id}`).join(",") : "";
        tag = `mid_turn_send ${ids}`;
        title = `mid_turn_send ${ids}`;
        subord = `${ev.chars} ch`;
      } else if (ev.event === "final_send") {
        cat = "tg_final";
        const turnEnd = EVENTS.find(e => e.event === "turn_end");
        const sendRtt = turnEnd ? Math.round(ev.tMs - turnEnd.tMs) : 0;
        const statusId = ev.replaced_status_id;
        tag = `final_send #${ev.msg_id ?? "?"} · ${sendRtt}ms`;
        title = statusId
          ? `final_send #${ev.msg_id} (retiring #${statusId} in ${Math.round(endMs - ev.tMs)}ms)`
          : `final_send #${ev.msg_id}`;
        subord = `${ev.chars} ch HTML`;
      }

      spans.push({
        id: `tg-${spans.length}`,
        side: "right",
        startMs: ev.tMs,
        endMs,
        lineNo: ev.lineNo || 0,
        cat,
        tag,
        title,
        subord,
        bodyText,
        mono: false,
        rich,
        isPoint: false,
        isSilence: false,
        innerMarks: []
      });
    }

    return spans;
  }

  const LEFT_MODEL = buildLeftModel();
  const LEFT_SPANS = LEFT_MODEL.spans;
  const LEFT_RAW_POINTS = LEFT_MODEL.rawPoints;
  const LEFT_COMPACT_POINTS = LEFT_MODEL.compactPoints;
  const RIGHT_SPANS = buildRightTelegram();

  function defaultScaleForTotalMs(ms) {
    if (ms <= 25000) return 80;
    if (ms <= 100000) return 32;
    if (ms <= 250000) return 20;
    return 12;
  }

  const state = {
    view: "timeline",
    order: "asc",
    gran: "raw",
    pxPerSec: defaultScaleForTotalMs(TOTAL_MS),
    hoveredId: null,
    lockedId: null
  };

  let currentLeftSpans = LEFT_SPANS;
  let currentLeftPoints = LEFT_RAW_POINTS;
  let allById = new Map();
  let overlapsAll = [];
  let overlapsById = new Map();
  let navEvents = [];

  function findRightAtMs(tMs) {
    for (let i = 0; i < RIGHT_SPANS.length; i += 1) {
      const r = RIGHT_SPANS[i];
      if (tMs >= r.startMs - 1e-6 && (tMs < r.endMs - 1e-6 || (i === RIGHT_SPANS.length - 1 && tMs <= r.endMs + 1e-6))) {
        return r;
      }
    }
    return RIGHT_SPANS[RIGHT_SPANS.length - 1] || null;
  }

  function eventAnchorMs(item) {
    return item.isLeftPoint ? item.tMs : item.startMs;
  }

  function rebuildNavEvents() {
    const items = [
      ...currentLeftSpans.filter(s => !s.isSilence),
      ...currentLeftPoints,
      ...RIGHT_SPANS
    ];
    items.sort((a, b) =>
      (eventAnchorMs(a) - eventAnchorMs(b)) ||
      ((a.lineNo || 0) - (b.lineNo || 0)) ||
      a.id.localeCompare(b.id)
    );
    navEvents = state.order === "desc" ? items.reverse() : items;
  }

  function recomputeModel() {
    currentLeftSpans = LEFT_SPANS;
    currentLeftPoints = state.gran === "raw" ? LEFT_RAW_POINTS : LEFT_COMPACT_POINTS;
    allById = new Map([...currentLeftSpans, ...currentLeftPoints, ...RIGHT_SPANS].map(s => [s.id, s]));
    overlapsAll = [];
    overlapsById = new Map([...currentLeftSpans, ...currentLeftPoints, ...RIGHT_SPANS].map(s => [s.id, []]));

    for (const l of currentLeftSpans) {
      for (const r of RIGHT_SPANS) {
        const sMs = Math.max(l.startMs, r.startMs);
        const eMs = Math.min(l.endMs, r.endMs);
        if (sMs < eMs - 1e-6) {
          const ov = {
            idx: 0,
            left: l,
            right: r,
            startMs: sMs,
            endMs: eMs,
            durMs: eMs - sMs,
            isPoint: false
          };
          overlapsAll.push(ov);
          overlapsById.get(l.id).push({ counterpart: r, ...ov });
          overlapsById.get(r.id).push({ counterpart: l, ...ov });
        }
      }
    }

    for (const pt of currentLeftPoints) {
      const r = findRightAtMs(pt.tMs);
      if (r) {
        const ov = {
          idx: 0,
          left: pt,
          right: r,
          startMs: pt.tMs,
          endMs: pt.tMs,
          durMs: 0,
          isPoint: true
        };
        overlapsAll.push(ov);
        overlapsById.get(pt.id).push({ counterpart: r, ...ov });
        overlapsById.get(r.id).push({ counterpart: pt, ...ov });
      }
    }

    overlapsAll.sort((a, b) => (a.startMs - b.startMs) || (a.isPoint === b.isPoint ? 0 : (a.isPoint ? -1 : 1)));
    overlapsAll.forEach((ov, i) => {
      ov.idx = i + 1;
    });

    if (state.lockedId && !allById.has(state.lockedId)) state.lockedId = null;
    if (state.hoveredId && !allById.has(state.hoveredId)) state.hoveredId = null;
    rebuildNavEvents();

    const durCount = currentLeftSpans.filter(s => !s.isSilence).length;
    document.getElementById("leftColSub").textContent =
      `${durCount} durational + ${currentLeftPoints.length} point (${AGY_COUNT} ${STREAM_KIND} events)`;

    const userEv = EVENTS.find(e => e.event === "user_message_received");
    const statusEv = EVENTS.find(e => e.event === "status_sent");
    const finalEv = EVENTS.find(e => e.event === "final_send");
    const chain = [
      userEv && userEv.msg_id ? `#${userEv.msg_id}` : null,
      statusEv && statusEv.msg_id ? `#${statusEv.msg_id}` : null,
      finalEv && finalEv.msg_id ? `#${finalEv.msg_id}` : null
    ].filter(Boolean).join(" → ");
    document.getElementById("rightColSub").textContent =
      `${RIGHT_SPANS.length} visible states${chain ? ` (${chain})` : ""}`;
  }

  // DOM refs
  const heroSubEl = document.getElementById("heroSub");
  const heroStatsEl = document.getElementById("heroStats");
  const timelineOnlyControlsEl = document.getElementById("timelineOnlyControls");
  const jumpRowEl = document.getElementById("jumpRow");
  const scaleSliderEl = document.getElementById("scaleSlider");
  const scaleReadoutEl = document.getElementById("scaleReadout");
  const timelineSectionEl = document.getElementById("timelineSection");
  const overlapsSectionEl = document.getElementById("overlapsSection");
  const rawLogSectionEl = document.getElementById("rawLogSection");
  const timelineStageEl = document.getElementById("timelineStage");
  const gridlinesLayerEl = document.getElementById("gridlinesLayer");
  const laneLeftEl = document.getElementById("laneLeft");
  const axisLaneEl = document.getElementById("axisLane");
  const laneRightEl = document.getElementById("laneRight");
  const guidesLayerEl = document.getElementById("guidesLayer");
  const crosshairLineEl = document.getElementById("crosshairLine");
  const crosshairPillEl = document.getElementById("crosshairPill");
  const inspectorBadgeEl = document.getElementById("inspectorBadge");
  const inspectorSummaryEl = document.getElementById("inspectorSummary");
  const inspectorDetailEl = document.getElementById("inspectorDetail");
  const inspectorOverlapsEl = document.getElementById("inspectorOverlaps");
  const clearLockBtnEl = document.getElementById("clearLockBtn");
  const stickyDockEl = document.querySelector(".sticky-dock");
  const prevEventBtnEl = document.getElementById("prevEventBtn");
  const nextEventBtnEl = document.getElementById("nextEventBtn");
  const navCounterEl = document.getElementById("navCounter");
  const overlapsTbodyEl = document.getElementById("overlapsTbody");
  const rawLogTbodyEl = document.getElementById("rawLogTbody");
  const rawFilterInputEl = document.getElementById("rawFilterInput");
  const footnotesEl = document.getElementById("footnotesEl");

  (function initDynamicMetadataAndControls() {
    const startWall = RAW_EVENTS[0].ts;
    const endWall = RAW_EVENTS[RAW_EVENTS.length - 1].ts;
    const toolsCount = RAW_EVENTS.filter(e =>
      e.update_kind === "tool_call" ||
      (e.event === "cli_step_update" && e.step_type === "tool" && (e.cli_tool_phase === "start" || e.cli_tool_phase === "point"))
    ).length;
    const thoughtsCount = RAW_EVENTS.filter(e =>
      e.update_kind === "agent_thought_chunk" ||
      (e.event === "cli_step_update" && e.step_type === "agent_response" && e.thought_chars > 0)
    ).length;
    const msgChunksCount = RAW_EVENTS.filter(e =>
      e.update_kind === "agent_message_chunk" ||
      (e.event === "cli_step_update" && e.step_type === "agent_response" && e.chars > 0)
    ).length;
    const tgSentCount = RAW_EVENTS.filter(e => e.event === "status_sent").length;
    const tgEditsCount = RAW_EVENTS.filter(e => e.event === "status_edited").length;
    const tgFinalCount = RAW_EVENTS.filter(e => e.event === "final_send").length;
    const silenceMs = LEFT_SPANS.filter(s => s.isSilence).reduce((a, b) => a + (b.endMs - b.startMs), 0);
    const silencePct = ((silenceMs / TOTAL_MS) * 100).toFixed(1);

    const statusEv = EVENTS.find(e => e.event === "status_sent");
    const finalEv = EVENTS.find(e => e.event === "final_send");
    const userEv = EVENTS[0];

    document.getElementById("heroTitle").textContent = `agy ${STREAM_KIND} Stream & Telegram Message Timeline`;
    document.getElementById("leftColTitle").textContent = `agy ${STREAM_KIND} Stream`;
    document.getElementById("overlapsLeftTh").textContent = `agy ${STREAM_KIND} Stream Span`;

    if (IS_CLI) {
      document.getElementById("leftLegend").innerHTML =
        `<span class="legend-title">agy CLI Stream:</span>` +
        `<span class="legend-item"><i class="swatch" style="background:var(--c-cmd)"></i>tool / setup (durational)</span>` +
        `<span class="legend-item"><i class="swatch" style="background:var(--c-plan)"></i>plan / steps tool</span>` +
        `<span class="legend-item"><i class="swatch point-bar"></i>● point / ▬ short tool (&lt;1s)</span>` +
        `<span class="legend-item"><i class="swatch dashed"></i>(no agy events)</span>`;
    }

    const durHint = IS_CLI
      ? "<code>tool</code> / <code>cli_start</code>"
      : (CLI_COUNT > 0 ? "<code>tool_call</code> / <code>tool</code> / setup" : "<code>tool_call</code> / <code>session_setup</code>");

    heroSubEl.innerHTML =
      `Direct wire-level comparison from <code>${escapeHtml(META.trace_file)}</code> lines ` +
      `<strong>${META.start_line}–${META.end_line}</strong> ` +
      `(topic <code>${userEv.tid ?? "?"}</code>, prompt <code>#${userEv.msg_id ?? "?"}</code>` +
      `${statusEv ? `, status <code>#${statusEv.msg_id}</code>` : ""}` +
      `${finalEv ? `, reply <code>#${finalEv.msg_id}</code>` : ""}; ` +
      `<em>${escapeHtml(startWall.slice(0, 23))} → ${escapeHtml(endWall.slice(11))}</em>, ` +
      `<strong>${(TOTAL_MS / 1000).toFixed(3)}s</strong>). Left lane shows matched durational intervals (${durHint}), exact zero-duration wire point events (<code>●</code>), and uniform <code>(no agy events)</code> silence gaps.`;

    heroStatsEl.innerHTML = [
      { num: `${(TOTAL_MS / 1000).toFixed(3)}s`, label: "Total Span" },
      { num: `${RAW_EVENTS.length}`, label: "Trace Events" },
      { num: `${toolsCount} / ${thoughtsCount} / ${msgChunksCount}`, label: IS_CLI ? "Tools / Thoughts / Deltas" : "Tools / Thoughts / Chunks" },
      { num: `${tgSentCount} + ${tgEditsCount} + ${tgFinalCount}`, label: "Sent / Edits / Final" }
    ].map(s => `<div class="stat-pill"><span class="stat-num">${s.num}</span><span class="stat-label">${s.label}</span></div>`).join("");

    document.getElementById("rawLogTabBtn").textContent = `Raw Trace Log (${RAW_EVENTS.length})`;
    document.getElementById("srcFilterAllBtn").textContent = `All (${RAW_EVENTS.length})`;
    const acpBtn = document.getElementById("srcFilterAcpBtn");
    const cliBtn = document.getElementById("srcFilterCliBtn");
    acpBtn.textContent = `acp (${ACP_COUNT})`;
    cliBtn.textContent = `cli (${CLI_COUNT})`;
    acpBtn.style.display = (ACP_COUNT > 0 || CLI_COUNT === 0) ? "" : "none";
    cliBtn.style.display = CLI_COUNT > 0 ? "" : "none";
    document.getElementById("srcFilterStatusBtn").textContent = `status (${STATUS_COUNT})`;
    document.getElementById("srcFilterBridgeBtn").textContent = `bridge (${BRIDGE_COUNT})`;
    rawFilterInputEl.placeholder = IS_CLI
      ? `Filter ${RAW_EVENTS.length} events (e.g. cli_step_update, agent_response, exit_plan_mode, dedup)...`
      : `Filter ${RAW_EVENTS.length} events (e.g. tool_call, agent_thought_chunk, dedup, throttled)...`;

    // Build data-driven Jump Buttons
    const jumps = [];
    jumps.push({ label: `Start (0:00)`, s: 0, e: Math.min(TOTAL_MS, 5000) });

    const firstTool = LEFT_SPANS.find(s => s.title.startsWith("tool_call:") || s.title.startsWith("tool:"));
    if (firstTool) {
      jumps.push({
        label: `First tool (${fmtElapsedShort(firstTool.startMs)})`,
        s: Math.max(0, firstTool.startMs - 500),
        e: Math.min(TOTAL_MS, firstTool.endMs + 2000),
        scale: TOTAL_MS > 40000 ? 80 : null
      });
    }

    const silences = LEFT_SPANS.filter(s => s.isSilence && (s.endMs - s.startMs) >= 1000);
    if (silences.length) {
      const longestSil = silences.reduce((a, b) => (b.endMs - b.startMs) > (a.endMs - a.startMs) ? b : a);
      jumps.push({
        label: `Longest gap (${fmtDurMs(longestSil.endMs - longestSil.startMs)})`,
        s: longestSil.startMs,
        e: longestSil.endMs
      });
    }

    const exitPlanSpan = LEFT_SPANS.find(s => s.title.includes("exit_plan_mode"));
    if (exitPlanSpan) {
      jumps.push({
        label: `exit_plan_mode (${fmtElapsedShort(exitPlanSpan.startMs)})`,
        s: exitPlanSpan.startMs,
        e: exitPlanSpan.endMs
      });
    }

    const firstMsgPt = LEFT_RAW_POINTS.find(p => p.updateKind === "agent_message_chunk" || p.updateKind === "agent_response_delta");
    if (firstMsgPt) {
      jumps.push({
        label: `First msg chunk (${fmtElapsedShort(firstMsgPt.tMs)})`,
        s: Math.max(0, firstMsgPt.tMs - 500),
        e: TOTAL_MS,
        scale: 220
      });
    } else {
      jumps.push({
        label: `Turn End (${fmtElapsedShort(TOTAL_MS)})`,
        s: Math.max(0, TOTAL_MS - 3000),
        e: TOTAL_MS,
        scale: 120
      });
    }

    const jumpFrag = document.createDocumentFragment();
    const jLabel = document.createElement("span");
    jLabel.className = "control-label";
    jLabel.textContent = "Jump";
    jumpFrag.appendChild(jLabel);
    for (const j of jumps) {
      const b = document.createElement("button");
      b.type = "button";
      b.className = "jump-btn";
      b.textContent = j.label;
      b.dataset.jumpStart = String(j.s / 1000);
      b.dataset.jumpEnd = String(j.e / 1000);
      if (j.scale) b.dataset.jumpScale = String(j.scale);
      b.addEventListener("click", () => {
        const desiredScale = b.dataset.jumpScale ? Number(b.dataset.jumpScale) : null;
        if (desiredScale && state.pxPerSec < desiredScale) setScale(desiredScale);
        scrollToTimeMs((j.s + j.e) / 2);
      });
      jumpFrag.appendChild(b);
    }
    jumpRowEl.replaceChildren(jumpFrag);

    scaleSliderEl.value = String(state.pxPerSec);
    scaleReadoutEl.textContent = `${state.pxPerSec} px/s`;
    for (const b of document.querySelectorAll("[data-scale]")) {
      b.classList.toggle("active", Number(b.dataset.scale) === state.pxPerSec);
    }

    const throttledEdits = RAW_EVENTS.filter(e => e.event === "status_edited" && e.is_throttled).length;
    const dedupSkips = RAW_EVENTS.filter(e => e.event === "status_progress" && e.action === "dedup").length;
    footnotesEl.innerHTML =
      `<p><strong>Source fidelity:</strong> Generated by <code>/home/agy/bridge/tools/trace_timeline.py</code> from <code>${escapeHtml(META.trace_path)}</code> lines <code>${META.start_line}–${META.end_line}</code> (${RAW_EVENTS.length} events, transcript enriched: <code>${META.transcript_used ? "yes" : "no"}</code>). Every millisecond from <code>+0:00.000</code> to <code>${fmtElapsed(TOTAL_MS, 3)}</code> is accounted for cleanly on both sides.</p>` +
      `<p><strong>Durational vs. point model:</strong> <code>${silencePct}%</code> of the turn (${fmtDurMs(silenceMs)}) had no active tool or setup running and is rendered uniformly as <code>(no agy events)</code>, with all <code>${LEFT_RAW_POINTS.length}</code> instantaneous ${STREAM_KIND} wire events pinned at their exact <code>tMs</code>. Telegram performed <code>${tgSentCount}</code> create, <code>${tgEditsCount}</code> edits (${throttledEdits} throttle-coalesced, ${dedupSkips} dedup skips), and <code>${tgFinalCount}</code> final reply.</p>`;
  })();

  function yForMs(ms) {
    const deltaMs = state.order === "asc" ? ms : TOTAL_MS - ms;
    return PAD_TOP + (deltaMs / 1000) * state.pxPerSec;
  }

  function msForY(yPx) {
    const secOffset = (yPx - PAD_TOP) / state.pxPerSec;
    const rawMs = state.order === "asc" ? secOffset * 1000 : TOTAL_MS - secOffset * 1000;
    return Math.max(0, Math.min(TOTAL_MS, rawMs));
  }

  function stageHeight() {
    return Math.ceil(PAD_TOP + (TOTAL_MS / 1000) * state.pxPerSec + PAD_BOTTOM);
  }

  function chooseGridStepSec() {
    if (state.pxPerSec >= 150) return { minor: 0.2, mid: 1, major: 5, prec: 1 };
    if (state.pxPerSec >= 60) return { minor: 1, mid: 5, major: 10, prec: 0 };
    if (state.pxPerSec >= 24) return { minor: 2, mid: 5, major: 15, prec: 0 };
    if (state.pxPerSec >= 14) return { minor: 5, mid: 15, major: 30, prec: 0 };
    return { minor: 10, mid: 30, major: 60, prec: 0 };
  }

  function renderTimeline() {
    recomputeModel();
    const totalH = stageHeight();
    timelineStageEl.style.height = `${totalH}px`;
    laneLeftEl.style.height = `${totalH}px`;
    axisLaneEl.style.height = `${totalH}px`;
    laneRightEl.style.height = `${totalH}px`;

    const gridFrag = document.createDocumentFragment();
    const axisFrag = document.createDocumentFragment();

    const addGridAndLabel = (ms, cls, labelMain, labelSub = "") => {
      const y = yForMs(ms);
      const line = document.createElement("div");
      line.className = `gridline ${cls}`;
      line.style.top = `${y.toFixed(2)}px`;
      gridFrag.appendChild(line);

      if (labelMain !== null) {
        const lbl = document.createElement("div");
        lbl.className = `axis-label ${cls}`;
        lbl.style.top = `${y.toFixed(2)}px`;
        lbl.innerHTML = labelSub ? `${labelMain}<span class="axis-wall">${labelSub}</span>` : labelMain;
        axisFrag.appendChild(lbl);
      }
    };

    addGridAndLabel(0, "edge", "+0:00.0");
    const step = chooseGridStepSec();
    const maxSec = TOTAL_MS / 1000;
    for (let k = 1; k * step.minor < maxSec - 0.15; k += 1) {
      const sec = +(k * step.minor).toFixed(3);
      const ms = sec * 1000;
      const isMajor = Math.abs((sec % step.major)) < 1e-6 || Math.abs((sec % step.major) - step.major) < 1e-6;
      const isMid = !isMajor && (Math.abs((sec % step.mid)) < 1e-6 || Math.abs((sec % step.mid) - step.mid) < 1e-6);
      const cls = isMajor ? "major" : (isMid ? "mid" : "minor");

      let lbl = null;
      let sub = "";
      if (isMajor) {
        lbl = fmtElapsed(ms, step.prec);
        sub = fmtWallClock(ms, false);
      } else if (isMid && step.mid * state.pxPerSec >= 34) {
        lbl = fmtElapsed(ms, step.prec);
      } else if (!isMid && step.minor * state.pxPerSec >= 28) {
        lbl = fmtElapsed(ms, step.prec);
      }
      addGridAndLabel(ms, cls, lbl, sub);
    }
    addGridAndLabel(TOTAL_MS, "edge", fmtElapsed(TOTAL_MS, 2));

    const seenTicks = new Set();
    const addTicks = (items, sideClass) => {
      for (const item of items) {
        const tList = item.isLeftPoint ? [item.tMs] : [item.startMs, item.endMs];
        for (const ms of tList) {
          if (ms <= 0.1 || ms >= TOTAL_MS - 0.1) continue;
          const key = `${sideClass}:${ms.toFixed(1)}`;
          if (seenTicks.has(key)) continue;
          seenTicks.add(key);
          const tick = document.createElement("div");
          tick.className = `axis-tick ${sideClass}`;
          tick.style.top = `${yForMs(ms).toFixed(2)}px`;
          tick.style.background = (CATEGORY_META[item.cat] || CATEGORY_META.setup).color;
          axisFrag.appendChild(tick);
        }
      }
    };
    addTicks(currentLeftSpans, "left");
    addTicks(currentLeftPoints, "left");
    addTicks(RIGHT_SPANS, "right");

    gridlinesLayerEl.replaceChildren(gridFrag);
    axisLaneEl.replaceChildren(axisFrag);

    const renderLane = (items, containerEl) => {
      const frag = document.createDocumentFragment();
      for (const item of items) {
        const yA = yForMs(item.startMs);
        const yB = yForMs(item.endMs);
        const top = Math.min(yA, yB);
        const exactH = Math.abs(yB - yA);
        const meta = CATEGORY_META[item.cat] || CATEGORY_META.setup;

        const card = document.createElement("div");
        card.className = "stream-card";
        if (item.isSilence) card.classList.add("is-silence");
        card.dataset.id = item.id;
        card.tabIndex = 0;
        card.setAttribute("role", "button");
        card.setAttribute(
          "aria-label",
          `${item.title}, ${fmtElapsed(item.startMs)} to ${fmtElapsed(item.endMs)}, ${fmtDurMs(item.endMs - item.startMs)}`
        );
        card.style.setProperty("--accent", meta.color);
        card.style.setProperty("--card-bg", meta.bg);

        let tier = "tier-full";
        if (exactH < 11) tier = "tier-sliver";
        else if (exactH < 21) tier = "tier-micro";
        else if (exactH < 38) tier = "tier-line";
        else if (exactH < 56) tier = "tier-compact";
        card.classList.add(tier);

        if (tier === "tier-sliver") {
          const midY = (yA + yB) / 2;
          const renderH = Math.max(2.5, exactH);
          card.style.top = `${(midY - renderH / 2).toFixed(2)}px`;
          card.style.height = `${renderH.toFixed(2)}px`;
        } else {
          card.style.top = `${top.toFixed(2)}px`;
          card.style.height = `${exactH.toFixed(2)}px`;
        }

        const inner = document.createElement("div");
        inner.className = "card-inner";

        const topRow = document.createElement("div");
        topRow.className = "card-top";
        const titleWrap = document.createElement("div");
        titleWrap.className = "card-title-wrap";

        const titleEl = document.createElement("span");
        titleEl.className = "card-title";
        titleEl.textContent = item.title;
        titleWrap.appendChild(titleEl);

        if (item.subord) {
          const subEl = document.createElement("span");
          subEl.className = "card-subord";
          subEl.textContent = item.subord;
          titleWrap.appendChild(subEl);
        }
        topRow.appendChild(titleWrap);

        if (item.tag && !item.isSilence) {
          const tagEl = document.createElement("span");
          tagEl.className = "kind-tag";
          tagEl.textContent = item.tag;
          topRow.appendChild(tagEl);
        }
        inner.appendChild(topRow);

        const timesEl = document.createElement("div");
        timesEl.className = "card-times";
        const durMs = item.endMs - item.startMs;
        const durStr = fmtDurMs(durMs);
        timesEl.innerHTML = `<span class="t-range">${fmtCardTime(item.startMs, durMs)} → ${fmtCardTime(item.endMs, durMs)}</span> <span class="card-dur">(${durStr})</span>`;
        inner.appendChild(timesEl);

        if (item.bodyText && !item.isSilence && (tier === "tier-full" || (tier === "tier-compact" && exactH >= 48))) {
          const bodyEl = document.createElement("div");
          bodyEl.className = "card-body" + (item.mono ? " mono-body" : "");
          if (tier === "tier-compact") {
            bodyEl.textContent = item.bodyText.replace(/\s+/g, " ").trim();
          } else if (item.rich) {
            bodyEl.innerHTML = renderMiniMarkdown(item.bodyText);
          } else {
            bodyEl.textContent = item.bodyText;
          }
          inner.appendChild(bodyEl);
        }

        card.appendChild(inner);
        frag.appendChild(card);
      }
      containerEl.replaceChildren(frag);
      for (const bodyEl of containerEl.querySelectorAll(".card-body:not(.tier-compact *)")) {
        if (bodyEl.scrollHeight > bodyEl.clientHeight) {
          bodyEl.classList.add("is-clipped");
        }
      }
    };

    function renderLeftPoints(totalH) {
      const layer = document.createElement("div");
      layer.className = "points-layer";

      const pillH = 22;
      const foldH = 22;
      const previewH = 56;
      const gapPx = 2;

      const obstacles = [];
      const sliverItems = [];
      for (const sp of currentLeftSpans) {
        if (sp.isSilence) continue;
        const y1 = yForMs(sp.startMs);
        const y2 = yForMs(sp.endMs);
        const top = Math.min(y1, y2);
        const bot = Math.max(y1, y2);
        const exactH = bot - top;
        if (exactH < 11) {
          sliverItems.push({
            pt: {
              id: sp.id,
              cat: sp.cat,
              title: sp.title,
              subord: fmtDurMs(sp.endMs - sp.startMs),
              tMs: sp.startMs,
              bodyText: sp.bodyText,
              isSliverCallout: true,
              isLeftPoint: false,
              lineNo: sp.lineNo || 0
            },
            yExact: (y1 + y2) / 2,
            lineNo: sp.lineNo || 0
          });
        } else {
          obstacles.push({ top, bot });
        }
      }
      obstacles.sort((a, b) => a.top - b.top);

      const minY = PAD_TOP;
      const maxY = Math.max(minY + 10, totalH - 6);
      const gaps = [];
      let curTop = minY;
      for (const ob of obstacles) {
        if (ob.top > curTop + 1) gaps.push({ top: curTop, bot: ob.top });
        curTop = Math.max(curTop, ob.bot);
      }
      if (maxY > curTop + 1) gaps.push({ top: curTop, bot: maxY });

      const allCalloutItems = [
        ...currentLeftPoints.map(pt => ({
          pt: { ...pt, isSliverCallout: false },
          yExact: yForMs(pt.tMs),
          lineNo: pt.lineNo || 0
        })),
        ...sliverItems
      ].sort((a, b) => {
        if (Math.abs(a.yExact - b.yExact) > 0.5) return a.yExact - b.yExact;
        return state.order === "asc" ? (a.lineNo - b.lineNo) : (b.lineNo - a.lineNo);
      });

      for (const { pt, yExact } of allCalloutItems) {
        if (pt.isSliverCallout) continue;
        const meta = CATEGORY_META[pt.cat] || CATEGORY_META.setup;
        const hl = document.createElement("div");
        hl.className = "point-hairline";
        hl.dataset.pointId = pt.id;
        hl.style.top = `${yExact.toFixed(2)}px`;
        hl.style.setProperty("--accent", meta.color);
        hl.innerHTML = `<span class="point-dot"></span>`;
        layer.appendChild(hl);
      }

      const viableGaps = gaps.filter(g => (g.bot - 2) - (g.top + 2) >= foldH);
      const tallObs = obstacles.filter(ob => (ob.bot - 2) - (ob.top + 2) >= pillH);
      const byGap = new Map(viableGaps.map((g, gi) => [gi, []]));
      const inToolByOb = new Map(tallObs.map((ob, oi) => [oi, []]));
      const fallbackUnbounded = [];

      for (const item of allCalloutItems) {
        let matchedGap = -1;
        let matchedH = -1;
        for (let gi = 0; gi < viableGaps.length; gi += 1) {
          const g = viableGaps[gi];
          if (item.yExact >= g.top - 1.5 && item.yExact <= g.bot + 1.5) {
            const gh = g.bot - g.top;
            if (gh > matchedH) {
              matchedH = gh;
              matchedGap = gi;
            }
          }
        }
        if (matchedGap !== -1) {
          byGap.get(matchedGap).push(item);
          continue;
        }
        let matchedOb = -1;
        for (let oi = 0; oi < tallObs.length; oi += 1) {
          const ob = tallObs[oi];
          if (item.yExact >= ob.top && item.yExact <= ob.bot) {
            matchedOb = oi;
            break;
          }
        }
        if (matchedOb !== -1) {
          inToolByOb.get(matchedOb).push(item);
          continue;
        }
        if (viableGaps.length > 0) {
          let bestGi = 0;
          let bestDist = Infinity;
          for (let gi = 0; gi < viableGaps.length; gi += 1) {
            const g = viableGaps[gi];
            const dist = item.yExact < g.top ? (g.top - item.yExact) : (item.yExact > g.bot ? (item.yExact - g.bot) : 0);
            if (dist < bestDist) {
              bestDist = dist;
              bestGi = gi;
            }
          }
          byGap.get(bestGi).push(item);
        } else {
          fallbackUnbounded.push(item);
        }
      }

      const placedCalloutRects = [];

      const itemPriority = item => {
        const pt = item.pt;
        if (pt.isSliverCallout) return 4;
        if (pt.cat === "thought") return 3;
        if (pt.cat === "response") return 2;
        if (pt.subord === "no text") return 0;
        return 1;
      };

      const pickRep = cluster => {
        let best = cluster[0];
        let bestP = itemPriority(best);
        for (let i = 1; i < cluster.length; i += 1) {
          const p = itemPriority(cluster[i]);
          if (p > bestP) {
            best = cluster[i];
            bestP = p;
          }
        }
        return best;
      };

      const makeCalloutEl = (item, boxTop, boxH, compactPill, inToolFlag = false) => {
        const { pt, yExact } = item;
        const meta = CATEGORY_META[pt.cat] || CATEGORY_META.setup;
        if (!inToolFlag && Math.abs(boxTop + boxH / 2 - yExact) > boxH / 2 + 3) {
          const leader = document.createElement("div");
          leader.className = "point-leader";
          leader.dataset.pointId = pt.id;
          leader.style.setProperty("--accent", meta.color);
          const lTop = Math.min(yExact, boxTop + boxH / 2);
          const lBot = Math.max(yExact, boxTop + boxH / 2);
          leader.style.top = `${lTop.toFixed(2)}px`;
          leader.style.height = `${Math.max(2, lBot - lTop).toFixed(2)}px`;
          layer.appendChild(leader);
        }

        const showPreview = !compactPill && boxH >= 48 && pt.bodyText;
        const el = document.createElement("div");
        el.className =
          "point-callout" +
          (inToolFlag ? " pt-in-tool" : "") +
          (showPreview ? " has-preview" : "") +
          (pt.isSliverCallout ? " is-sliver-callout" : "");
        el.dataset.id = pt.id;
        el.tabIndex = 0;
        el.setAttribute("role", "button");
        el.setAttribute("aria-label", `${pt.title} at ${fmtElapsed(pt.tMs, 2)}`);
        el.style.setProperty("--accent", meta.color);
        if (pt.isSliverCallout) {
          el.style.setProperty("--card-bg", meta.bg);
        }
        el.style.top = `${boxTop.toFixed(2)}px`;
        el.style.height = `${boxH.toFixed(2)}px`;

        const previewHtml = showPreview
          ? `<div class="pt-preview">${escapeHtml(pt.bodyText.replace(/\s+/g, " ").trim())}</div>`
          : "";
        const subHtml = pt.subord ? `<span class="pt-subord">${escapeHtml(pt.subord)}</span>` : "";
        const bulletChar = pt.isSliverCallout ? "▬" : "●";
        el.innerHTML = `
          <div class="pt-top">
            <div class="pt-title-wrap">
              <span class="pt-bullet">${bulletChar}</span>
              <span class="pt-title">${escapeHtml(pt.title)}</span>
              ${subHtml}
            </div>
            <span class="pt-time">${fmtElapsed(pt.tMs, 2)}</span>
          </div>
          ${previewHtml}
        `;
        layer.appendChild(el);
        if (!inToolFlag) placedCalloutRects.push({ top: boxTop, bot: boxTop + boxH });
      };

      const makeFoldEl = (foldedItems, boxTop, boxH, labelOverride, inToolFlag = false) => {
        const first = foldedItems[0];
        const last = foldedItems[foldedItems.length - 1];
        const centerMs = (first.pt.tMs + last.pt.tMs) / 2;
        const fEl = document.createElement("div");
        fEl.className = "point-callout is-fold" + (inToolFlag ? " pt-in-tool" : "");
        fEl.dataset.id = first.pt.id;
        fEl.tabIndex = 0;
        fEl.setAttribute("role", "button");
        fEl.style.setProperty("--accent", "var(--c-setup)");
        fEl.style.top = `${boxTop.toFixed(2)}px`;
        fEl.style.height = `${boxH.toFixed(2)}px`;
        fEl.title =
          foldedItems
            .map(x => `${fmtElapsed(x.pt.tMs, 2)} ${x.pt.title}${x.pt.subord ? ` (${x.pt.subord})` : ""}`)
            .join("\n") + "\n\nClick to zoom in & expand";
        const label = labelOverride || `+${foldedItems.length} more (zoom in)`;
        fEl.innerHTML = `<div class="pt-top"><div class="pt-title-wrap"><span class="pt-bullet">●</span><span class="pt-title">${escapeHtml(label)}</span></div><span class="pt-time">${fmtElapsed(first.pt.tMs, 2)}</span></div>`;
        fEl.addEventListener("click", ev => {
          ev.stopPropagation();
          state.hoveredId = null;
          const nextScale = Math.min(300, Math.max(Math.round(state.pxPerSec * 2.5), 80));
          if (nextScale > state.pxPerSec) {
            setScale(nextScale);
          }
          scrollToTimeMs(centerMs);
        });
        layer.appendChild(fEl);
        if (!inToolFlag) placedCalloutRects.push({ top: boxTop, bot: boxTop + boxH });
      };

      const buildPackedBoxes = (items, maxFit, splitPx) => {
        const clusters = [];
        for (const it of items) {
          const prevCl = clusters[clusters.length - 1];
          if (!prevCl || it.yExact - prevCl.items[prevCl.items.length - 1].yExact > splitPx) {
            clusters.push({ items: [it], mode: "all" });
          } else {
            prevCl.items.push(it);
          }
        }
        const clusterCost = c => (c.mode === "all" ? c.items.length : (c.mode === "lead+fold" ? 2 : 1));
        let totalCost = clusters.reduce((s, c) => s + clusterCost(c), 0);
        while (totalCost > maxFit) {
          let bestIdx = -1;
          let bestLen = 1;
          for (let ci = 0; ci < clusters.length; ci += 1) {
            const c = clusters[ci];
            if (c.mode === "all" && c.items.length > 2 && clusterCost(c) > bestLen) {
              bestIdx = ci;
              bestLen = clusterCost(c);
            }
          }
          if (bestIdx !== -1) {
            clusters[bestIdx].mode = "lead+fold";
            totalCost = clusters.reduce((s, c) => s + clusterCost(c), 0);
            continue;
          }
          for (let ci = 0; ci < clusters.length; ci += 1) {
            const c = clusters[ci];
            if (clusterCost(c) > 1 && c.items.length > bestLen) {
              bestIdx = ci;
              bestLen = c.items.length;
            }
          }
          if (bestIdx !== -1) {
            clusters[bestIdx].mode = "fold";
            totalCost = clusters.reduce((s, c) => s + clusterCost(c), 0);
            continue;
          }
          break;
        }
        let keptClusters = clusters;
        let tailFoldItems = [];
        if (clusters.length > maxFit) {
          if (maxFit <= 1) {
            keptClusters = [];
            tailFoldItems = items;
          } else {
            keptClusters = clusters.slice(0, maxFit - 1);
            tailFoldItems = clusters.slice(maxFit - 1).flatMap(c => c.items);
          }
        }
        const boxes = [];
        for (const c of keptClusters) {
          if (c.mode === "all") {
            for (const it of c.items) {
              boxes.push({ kind: "item", item: it, yAnchor: it.yExact });
            }
          } else if (c.mode === "lead+fold") {
            const rep = pickRep(c.items);
            const rest = c.items.filter(x => x !== rep);
            boxes.push({ kind: "item", item: rep, yAnchor: c.items[0].yExact });
            boxes.push({
              kind: "fold",
              items: rest,
              label: `+${rest.length} more (zoom in)`,
              yAnchor: c.items[0].yExact + pillH + gapPx
            });
          } else {
            boxes.push({
              kind: "fold",
              items: c.items,
              label: `${c.items.length} events (zoom in)`,
              yAnchor: c.items[0].yExact
            });
          }
        }
        if (tailFoldItems.length) {
          boxes.push({
            kind: "fold",
            items: tailFoldItems,
            label: tailFoldItems.length === items.length
              ? `${tailFoldItems.length} events (zoom in)`
              : `+${tailFoldItems.length} more (zoom in)`,
            yAnchor: tailFoldItems[0].yExact
          });
        }
        return boxes;
      };

      const resolveBoxPositions = (boxes, heights, lo, hi) => {
        const ys = boxes.map((b, idx) => {
          const h = heights[idx];
          let y = b.yAnchor + 2;
          if (y + h > hi) y = b.yAnchor - h - 2;
          return Math.max(lo, Math.min(hi - h, y));
        });
        for (let k = 1; k < ys.length; k += 1) {
          const minAllowed = ys[k - 1] + heights[k - 1] + gapPx;
          if (ys[k] < minAllowed) ys[k] = minAllowed;
        }
        const maxLast = hi - heights[ys.length - 1];
        if (ys[ys.length - 1] > maxLast) ys[ys.length - 1] = maxLast;
        for (let k = ys.length - 2; k >= 0; k -= 1) {
          const maxAllowed = ys[k + 1] - heights[k] - gapPx;
          if (ys[k] > maxAllowed) ys[k] = Math.max(lo, maxAllowed);
        }
        return ys;
      };

      const renderRegion = (items, boundsTop, boundsBot, allowPreviews, inToolFlag, splitPx) => {
        if (!items.length) return;
        const lo = boundsTop + 2;
        const hi = boundsBot - 2;
        const avail = hi - lo;
        if (avail < foldH) return;

        const maxFit = Math.max(1, Math.floor((avail + gapPx) / (pillH + gapPx)));
        const boxes = buildPackedBoxes(items, maxFit, splitPx);
        const hasFold = boxes.some(b => b.kind === "fold");
        let heights = boxes.map(b =>
          (allowPreviews && !hasFold && b.kind === "item" && b.item.pt.cat === "thought" && b.item.pt.bodyText)
            ? previewH
            : (b.kind === "fold" ? foldH : pillH)
        );
        if (heights.reduce((a, b) => a + b, 0) + gapPx * Math.max(0, boxes.length - 1) > avail) {
          heights = boxes.map(b => (b.kind === "fold" ? foldH : pillH));
        }

        const ys = resolveBoxPositions(boxes, heights, lo, hi);
        for (let k = 0; k < boxes.length; k += 1) {
          const b = boxes[k];
          if (b.kind === "fold") {
            makeFoldEl(b.items, ys[k], heights[k], b.label, inToolFlag);
          } else {
            makeCalloutEl(b.item, ys[k], heights[k], heights[k] < 48, inToolFlag);
          }
        }
      };

      for (let gi = 0; gi < viableGaps.length; gi += 1) {
        renderRegion(byGap.get(gi), viableGaps[gi].top, viableGaps[gi].bot, true, false, 14);
      }
      for (let oi = 0; oi < tallObs.length; oi += 1) {
        renderRegion(inToolByOb.get(oi), tallObs[oi].top, tallObs[oi].bot, false, true, 24);
      }
      if (fallbackUnbounded.length) {
        renderRegion(fallbackUnbounded, minY, maxY, false, true, 24);
      }

      laneLeftEl.appendChild(layer);

      for (const silCard of laneLeftEl.querySelectorAll(".stream-card.is-silence")) {
        const cTop = parseFloat(silCard.style.top);
        const cH = parseFloat(silCard.style.height);
        const innerEl = silCard.querySelector(".card-inner");
        if (!innerEl) continue;
        const cBot = cTop + cH;
        if (cH < 24) {
          innerEl.style.display = "none";
          continue;
        }
        const insideCallouts = placedCalloutRects
          .filter(r => r.bot > cTop && r.top < cBot)
          .map(r => ({ top: Math.max(cTop, r.top), bot: Math.min(cBot, r.bot) }))
          .sort((a, b) => a.top - b.top);
        const freeIntervals = [];
        let cur = cTop + 3;
        for (const r of insideCallouts) {
          if (r.top > cur + 2) freeIntervals.push({ top: cur, bot: r.top - 2 });
          cur = Math.max(cur, r.bot + 2);
        }
        if (cBot - 3 > cur) freeIntervals.push({ top: cur, bot: cBot - 3 });
        const best = freeIntervals.reduce(
          (acc, f) => ((f.bot - f.top) > (acc.bot - acc.top) ? f : acc),
          { top: cTop, bot: cTop }
        );
        const freeH = best.bot - best.top;
        if (freeH < 22) {
          innerEl.style.display = "none";
        } else {
          innerEl.style.display = "flex";
          const localOffset = best.top - cTop + Math.min(18, Math.max(0, (freeH - 26) * 0.35));
          innerEl.style.top = `${localOffset.toFixed(1)}px`;
          const timesEl = innerEl.querySelector(".card-times");
          if (timesEl && freeH < 36) timesEl.style.display = "none";
        }
      }
    }

    renderLane(currentLeftSpans, laneLeftEl);
    renderLeftPoints(totalH);
    renderLane(RIGHT_SPANS, laneRightEl);
    applySelectionVisuals();
  }

  function updateEventNavUI() {
    const n = navEvents.length;
    if (!n) {
      navCounterEl.textContent = "0 / 0";
      prevEventBtnEl.disabled = true;
      nextEventBtnEl.disabled = true;
      return;
    }
    const idx = state.lockedId ? navEvents.findIndex(item => item.id === state.lockedId) : -1;
    if (idx >= 0) {
      navCounterEl.textContent = `${idx + 1} / ${n}`;
      prevEventBtnEl.disabled = idx <= 0;
      nextEventBtnEl.disabled = idx >= n - 1;
    } else {
      navCounterEl.textContent = `— / ${n}`;
      prevEventBtnEl.disabled = false;
      nextEventBtnEl.disabled = false;
    }
  }

  function applySelectionVisuals() {
    const activeId = state.lockedId || state.hoveredId;
    const activeItem = activeId ? allById.get(activeId) : null;

    for (const el of guidesLayerEl.querySelectorAll(".guide-band, .guide-date-pill")) {
      el.remove();
    }
    for (const el of timelineStageEl.querySelectorAll(".overlap-slice, .point-slice")) {
      el.remove();
    }

    const selectables = timelineStageEl.querySelectorAll(".stream-card, .point-callout");
    const hairlines = timelineStageEl.querySelectorAll(".point-hairline, .point-leader");

    if (!activeItem) {
      for (const el of selectables) {
        el.classList.remove("is-selected", "is-overlap", "is-dimmed");
      }
      for (const hl of hairlines) {
        hl.classList.remove("is-selected", "is-overlap", "is-dimmed");
      }
      inspectorBadgeEl.textContent = "Explore";
      inspectorBadgeEl.classList.remove("locked");
      inspectorSummaryEl.textContent = "Hover any agy interval, point pin, or Telegram message state to inspect alignment; click to lock.";
      inspectorDetailEl.style.display = "none";
      inspectorDetailEl.textContent = "";
      inspectorOverlapsEl.replaceChildren();
      clearLockBtnEl.style.display = "none";
      updateEventNavUI();
      return;
    }

    const overlaps = overlapsById.get(activeItem.id) || [];
    const overlapMap = new Map(overlaps.map(o => [o.counterpart.id, o]));

    for (const el of selectables) {
      const id = el.dataset.id;
      el.classList.remove("is-selected", "is-overlap", "is-dimmed");
      if (id === activeItem.id) {
        el.classList.add("is-selected");
      } else if (overlapMap.has(id)) {
        el.classList.add("is-overlap");
        const ov = overlapMap.get(id);
        if (el.classList.contains("stream-card")) {
          const cTop = parseFloat(el.style.top);
          if (ov.isPoint) {
            const pLine = document.createElement("div");
            pLine.className = "point-slice";
            pLine.style.top = `${(yForMs(ov.startMs) - cTop).toFixed(2)}px`;
            el.prepend(pLine);
          } else {
            const sY1 = yForMs(ov.startMs);
            const sY2 = yForMs(ov.endMs);
            const sliceTop = Math.min(sY1, sY2) - cTop;
            const sliceH = Math.max(2, Math.abs(sY2 - sY1));
            const slice = document.createElement("div");
            slice.className = "overlap-slice";
            slice.style.top = `${sliceTop.toFixed(2)}px`;
            slice.style.height = `${sliceH.toFixed(2)}px`;
            el.prepend(slice);
          }
        }
      } else {
        el.classList.add("is-dimmed");
      }
    }

    for (const hl of hairlines) {
      const pid = hl.dataset.pointId;
      hl.classList.remove("is-selected", "is-overlap", "is-dimmed");
      if (pid === activeItem.id) hl.classList.add("is-selected");
      else if (overlapMap.has(pid)) hl.classList.add("is-overlap");
      else hl.classList.add("is-dimmed");
    }

    if (activeItem.isLeftPoint) {
      const yP = yForMs(activeItem.tMs);
      const band = document.createElement("div");
      band.className = "guide-band";
      band.style.top = `${yP.toFixed(2)}px`;
      band.style.height = "2px";
      guidesLayerEl.appendChild(band);
      const pill = document.createElement("div");
      pill.className = "guide-date-pill";
      pill.style.top = `${yP.toFixed(2)}px`;
      pill.textContent = fmtElapsed(activeItem.tMs, 2);
      guidesLayerEl.appendChild(pill);
    } else {
      const yA = yForMs(activeItem.startMs);
      const yB = yForMs(activeItem.endMs);
      const bandTop = Math.min(yA, yB);
      const bandH = Math.max(2, Math.abs(yB - yA));

      const band = document.createElement("div");
      band.className = "guide-band";
      band.style.top = `${bandTop.toFixed(2)}px`;
      band.style.height = `${bandH.toFixed(2)}px`;
      guidesLayerEl.appendChild(band);

      const addPill = (y, text) => {
        const pill = document.createElement("div");
        pill.className = "guide-date-pill";
        pill.style.top = `${y.toFixed(2)}px`;
        pill.textContent = text;
        guidesLayerEl.appendChild(pill);
      };
      addPill(yA, fmtElapsed(activeItem.startMs, 2));
      if (Math.abs(yB - yA) >= 18) {
        addPill(yB, fmtElapsed(activeItem.endMs, 2));
      }
    }

    inspectorBadgeEl.textContent = state.lockedId ? "Locked" : "Inspecting";
    inspectorBadgeEl.classList.toggle("locked", Boolean(state.lockedId));
    clearLockBtnEl.style.display = state.lockedId ? "inline-block" : "none";

    if (activeItem.isLeftPoint) {
      inspectorSummaryEl.innerHTML =
        `<strong>● ${escapeHtml(activeItem.title)}</strong> (agy ${STREAM_KIND} point · ${fmtElapsed(activeItem.tMs, 3)} · <strong>0 ms</strong> · ${fmtWallClock(activeItem.tMs)})`;
    } else {
      const sideLabel = activeItem.side === "left" ? `agy ${STREAM_KIND}` : "Telegram";
      const durStr = fmtDurMs(activeItem.endMs - activeItem.startMs);
      inspectorSummaryEl.innerHTML =
        `<strong>${escapeHtml(activeItem.title)}</strong> (${sideLabel} · ${fmtElapsed(activeItem.startMs, 3)} → ${fmtElapsed(activeItem.endMs, 3)} · <strong>${durStr}</strong> · ${fmtWallClock(activeItem.startMs)})`;
    }

    if (activeItem.bodyText) {
      inspectorDetailEl.style.display = "block";
      inspectorDetailEl.classList.toggle("is-locked", Boolean(state.lockedId));
      if (activeItem.rich) {
        inspectorDetailEl.innerHTML = renderMiniMarkdown(activeItem.bodyText);
      } else {
        inspectorDetailEl.textContent = activeItem.bodyText;
      }
    } else {
      inspectorDetailEl.style.display = "none";
      inspectorDetailEl.classList.remove("is-locked");
    }

    const chipFrag = document.createDocumentFragment();
    const shownChips = overlaps.slice(0, 8);
    for (const ov of shownChips) {
      const chip = document.createElement("button");
      chip.type = "button";
      chip.className = "overlap-chip";
      chip.textContent = ov.isPoint && ov.counterpart.isLeftPoint
        ? `● ${fmtElapsed(ov.startMs, 2)} ${ov.counterpart.title}`
        : `${ov.counterpart.title} (${ov.isPoint ? "point" : fmtDurMs(ov.durMs)})`;
      chip.title = ov.isPoint
        ? `${fmtElapsed(ov.startMs, 3)} · Click to lock ${ov.counterpart.title}`
        : `${fmtElapsed(ov.startMs, 2)} → ${fmtElapsed(ov.endMs, 2)} · Click to lock ${ov.counterpart.title}`;
      chip.addEventListener("click", () => {
        state.lockedId = ov.counterpart.id;
        applySelectionVisuals();
      });
      chipFrag.appendChild(chip);
    }
    if (overlaps.length > shownChips.length) {
      const more = document.createElement("span");
      more.style.fontSize = "0.73rem";
      more.style.color = "var(--ink-faint)";
      more.textContent = `+${overlaps.length - shownChips.length} more`;
      chipFrag.appendChild(more);
    }
    inspectorOverlapsEl.replaceChildren(chipFrag);
    updateEventNavUI();
  }

  function renderOverlapsTable() {
    recomputeModel();
    const maxDur = Math.max(1, ...overlapsAll.map(o => o.durMs));
    const rows = state.order === "asc" ? overlapsAll : [...overlapsAll].reverse();
    const frag = document.createDocumentFragment();

    for (const ov of rows) {
      const tr = document.createElement("tr");
      const lc = (CATEGORY_META[ov.left.cat] || CATEGORY_META.setup).color;
      const rc = (CATEGORY_META[ov.right.cat] || CATEGORY_META.setup).color;
      const pct = ov.isPoint ? 0 : Math.max(4, Math.round((ov.durMs / maxDur) * 100));

      tr.innerHTML = `
        <td>${ov.idx}</td>
        <td class="mono-cell">${ov.isPoint ? fmtElapsed(ov.startMs, 3) : `${fmtElapsed(ov.startMs, 2)} → ${fmtElapsed(ov.endMs, 2)}`}<span class="cell-meta">${ov.isPoint ? fmtWallClock(ov.startMs) : `${fmtWallClock(ov.startMs)} – ${fmtWallClock(ov.endMs)}`}</span></td>
        <td>
          ${ov.isPoint
            ? `<span style="color:var(--ink-faint);font-size:0.78rem;">● 0 ms (point)</span>`
            : `<div class="dur-bar-wrap"><span>${fmtDurMs(ov.durMs)}</span><span class="dur-bar"><i style="width:${pct}%"></i></span></div>`
          }
        </td>
        <td>
          <span class="cell-title"><i class="swatch" style="background:${lc}"></i>${escapeHtml(ov.left.isLeftPoint ? `● ${ov.left.title}` : ov.left.title)}</span>
          <span class="cell-meta">${escapeHtml(ov.left.tag || "")} ${ov.left.subord ? `· ${escapeHtml(ov.left.subord)}` : ""}</span>
        </td>
        <td>
          <span class="cell-title"><i class="swatch" style="background:${rc}"></i>${escapeHtml(ov.right.title)}</span>
          <span class="cell-meta">${escapeHtml(ov.right.tag || "")} ${ov.right.subord ? `· ${escapeHtml(ov.right.subord)}` : ""}</span>
        </td>
      `;
      tr.addEventListener("click", () => {
        switchView("timeline");
        state.lockedId = ov.left.id;
        applySelectionVisuals();
        scrollToTimeMs((ov.startMs + ov.endMs) / 2);
      });
      frag.appendChild(tr);
    }
    overlapsTbodyEl.replaceChildren(frag);
  }

  let rawSrcFilter = "all";
  function renderRawLogTable() {
    const q = rawFilterInputEl.value.trim().toLowerCase();
    const list = state.order === "asc" ? EVENTS : [...EVENTS].reverse();
    const frag = document.createDocumentFragment();

    for (const ev of list) {
      if (rawSrcFilter !== "all" && ev.src !== rawSrcFilter) continue;
      const detailParts = [];
      if (ev.update_kind) detailParts.push(ev.update_kind);
      if (ev.step_type) detailParts.push(ev.step_type);
      if (ev.tool) detailParts.push(ev.tool_detail ? `tool=${ev.tool} (${ev.tool_detail})` : `tool=${ev.tool}`);
      if (ev.status) detailParts.push(`status=${ev.status}`);
      if (ev.state) detailParts.push(`state=${ev.state}`);
      if (ev.action) detailParts.push(`action=${ev.action}`);
      if (ev.coalesced_count !== undefined && ev.coalesced_count > 1) detailParts.push(`coalesced=${ev.coalesced_count}`);
      if (ev.first_queued_lag_ms !== undefined && ev.is_throttled) detailParts.push(`first_lag=${ev.first_queued_lag_ms}ms`);
      else if (ev.lag_ms !== undefined) detailParts.push(`lag=${ev.lag_ms}ms`);
      if (ev.delay_s !== undefined) detailParts.push(`delay=${ev.delay_s}s`);
      if (ev.msg_id !== undefined) detailParts.push(`msg=${ev.msg_id}`);
      if (ev.chars !== undefined) detailParts.push(`chars=${ev.chars}`);
      if (ev.used !== undefined) detailParts.push(`used=${ev.used.toLocaleString()}`);
      if (ev.duration_seconds !== undefined && ev.duration_seconds !== null) detailParts.push(`dur=${Number(ev.duration_seconds).toFixed(1)}s`);
      if (ev.total_tokens !== undefined && ev.total_tokens !== null) detailParts.push(`tokens=${ev.total_tokens.toLocaleString()}`);
      if (ev.chunk_idx !== undefined) detailParts.push(`chunk=#${ev.chunk_idx}`);
      if (ev.full_text) detailParts.push(ev.full_text);
      else if (ev.preview) detailParts.push(ev.preview);
      const detailStr = detailParts.join(" · ");

      if (q) {
        const hay = `${ev.lineNo} ${ev.src} ${ev.event} ${detailStr}`.toLowerCase();
        if (!hay.includes(q)) continue;
      }

      const tr = document.createElement("tr");
      tr.innerHTML = `
        <td class="mono-cell">${ev.lineNo}</td>
        <td class="mono-cell">${fmtElapsed(ev.tMs, 3)}</td>
        <td class="mono-cell">${ev.ts.slice(11, 23)}</td>
        <td><strong>${escapeHtml(ev.src)}</strong></td>
        <td class="mono-cell">${escapeHtml(ev.event)}</td>
        <td title="${escapeHtml(detailStr)}" style="max-width:460px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap;">${escapeHtml(detailStr)}</td>
      `;
      tr.addEventListener("click", () => {
        switchView("timeline");
        scrollToTimeMs(ev.tMs);
      });
      frag.appendChild(tr);
    }
    rawLogTbodyEl.replaceChildren(frag);
  }

  function scrollToTimeMs(targetMs) {
    const dockH = stickyDockEl ? stickyDockEl.getBoundingClientRect().height : 0;
    const anchorOffset = dockH + Math.max(44, (window.innerHeight - dockH) * 0.34);
    const targetY = timelineStageEl.getBoundingClientRect().top + window.scrollY + yForMs(targetMs) - anchorOffset;
    window.scrollTo({ top: Math.max(0, targetY), behavior: "smooth" });
  }

  function jumpRelativeEvent(delta) {
    if (!navEvents.length) return;
    if (state.view !== "timeline") switchView("timeline");
    const n = navEvents.length;
    let targetIdx = -1;
    const curIdx = state.lockedId ? navEvents.findIndex(item => item.id === state.lockedId) : -1;
    if (curIdx >= 0) {
      targetIdx = Math.max(0, Math.min(n - 1, curIdx + delta));
    } else {
      const dockH = stickyDockEl ? stickyDockEl.getBoundingClientRect().height : 0;
      const anchorViewportY = dockH + Math.max(44, (window.innerHeight - dockH) * 0.34);
      const stageRect = timelineStageEl.getBoundingClientRect();
      const refStageY = anchorViewportY - stageRect.top;
      if (delta > 0) {
        targetIdx = navEvents.findIndex(item => yForMs(eventAnchorMs(item)) > refStageY + 4);
        if (targetIdx === -1) targetIdx = n - 1;
      } else {
        for (let i = n - 1; i >= 0; i -= 1) {
          if (yForMs(eventAnchorMs(navEvents[i])) < refStageY - 4) {
            targetIdx = i;
            break;
          }
        }
        if (targetIdx === -1) targetIdx = 0;
      }
    }
    const target = navEvents[targetIdx];
    if (!target) return;
    state.lockedId = target.id;
    applySelectionVisuals();
    scrollToTimeMs(eventAnchorMs(target));
  }

  function switchView(nextView) {
    state.view = nextView;
    for (const btn of document.querySelectorAll("[data-view]")) {
      btn.classList.toggle("active", btn.dataset.view === nextView);
    }
    const isTimeline = nextView === "timeline";
    timelineSectionEl.style.display = isTimeline ? "block" : "none";
    timelineOnlyControlsEl.style.display = isTimeline ? "flex" : "none";
    jumpRowEl.style.display = isTimeline ? "flex" : "none";
    overlapsSectionEl.classList.toggle("active", nextView === "overlaps");
    rawLogSectionEl.classList.toggle("active", nextView === "rawlog");
  }

  function setScale(nextScale) {
    state.pxPerSec = nextScale;
    scaleSliderEl.value = String(nextScale);
    scaleReadoutEl.textContent = `${nextScale} px/s`;
    for (const b of document.querySelectorAll("[data-scale]")) {
      b.classList.toggle("active", Number(b.dataset.scale) === nextScale);
    }
    renderTimeline();
  }

  function setGranularity(nextGran) {
    state.gran = nextGran;
    for (const b of document.querySelectorAll("[data-gran]")) {
      b.classList.toggle("active", b.dataset.gran === nextGran);
    }
    renderTimeline();
    renderOverlapsTable();
  }

  // Interactive Listeners
  timelineStageEl.addEventListener("mouseover", e => {
    const target = e.target.closest("[data-id]");
    const nextId = target ? target.dataset.id : null;
    if (nextId !== state.hoveredId) {
      state.hoveredId = nextId;
      if (!state.lockedId) applySelectionVisuals();
    }
  });

  timelineStageEl.addEventListener("mouseleave", () => {
    crosshairLineEl.style.display = "none";
    if (state.hoveredId !== null) {
      state.hoveredId = null;
      if (!state.lockedId) applySelectionVisuals();
    }
  });

  timelineStageEl.addEventListener("mousemove", e => {
    const rect = timelineStageEl.getBoundingClientRect();
    const relY = e.clientY - rect.top;
    if (relY < PAD_TOP || relY > rect.height - PAD_BOTTOM) {
      crosshairLineEl.style.display = "none";
      return;
    }
    const ms = msForY(relY);
    const snappedY = yForMs(ms);
    crosshairLineEl.style.display = "block";
    crosshairLineEl.style.top = `${snappedY.toFixed(2)}px`;
    crosshairPillEl.textContent = `${fmtElapsed(ms, 2)} · ${fmtWallClock(ms)}`;
  });

  timelineStageEl.addEventListener("click", e => {
    const target = e.target.closest("[data-id]");
    if (!target) {
      if (state.lockedId) {
        state.lockedId = null;
        applySelectionVisuals();
      }
      return;
    }
    const id = target.dataset.id;
    state.lockedId = state.lockedId === id ? null : id;
    applySelectionVisuals();
  });

  timelineStageEl.addEventListener("keydown", e => {
    if (e.key === "Enter" || e.key === " ") {
      const target = e.target.closest("[data-id]");
      if (target) {
        e.preventDefault();
        const id = target.dataset.id;
        state.lockedId = state.lockedId === id ? null : id;
        applySelectionVisuals();
      }
    }
  });

  clearLockBtnEl.addEventListener("click", () => {
    state.lockedId = null;
    applySelectionVisuals();
  });

  prevEventBtnEl.addEventListener("click", () => jumpRelativeEvent(-1));
  nextEventBtnEl.addEventListener("click", () => jumpRelativeEvent(1));

  window.addEventListener("keydown", e => {
    if (e.key === "Escape" && state.lockedId) {
      state.lockedId = null;
      applySelectionVisuals();
      return;
    }
    if (state.view !== "timeline" || e.metaKey || e.ctrlKey || e.altKey) return;
    const tag = ((e.target && e.target.tagName) || "").toUpperCase();
    if (tag === "INPUT" || tag === "TEXTAREA" || tag === "SELECT" || (e.target && e.target.isContentEditable)) return;
    if (e.key === "[" || e.key === "p") {
      e.preventDefault();
      jumpRelativeEvent(-1);
    } else if (e.key === "]" || e.key === "n") {
      e.preventDefault();
      jumpRelativeEvent(1);
    }
  });

  for (const btn of document.querySelectorAll("[data-view]")) {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  }

  for (const btn of document.querySelectorAll("[data-order]")) {
    btn.addEventListener("click", () => {
      state.order = btn.dataset.order;
      for (const b of document.querySelectorAll("[data-order]")) {
        b.classList.toggle("active", b === btn);
      }
      rebuildNavEvents();
      renderTimeline();
      renderOverlapsTable();
      renderRawLogTable();
    });
  }

  for (const btn of document.querySelectorAll("[data-gran]")) {
    btn.addEventListener("click", () => setGranularity(btn.dataset.gran));
  }

  for (const btn of document.querySelectorAll("[data-scale]")) {
    btn.addEventListener("click", () => setScale(Number(btn.dataset.scale)));
  }

  scaleSliderEl.addEventListener("input", () => {
    setScale(Number(scaleSliderEl.value));
  });

  rawFilterInputEl.addEventListener("input", renderRawLogTable);
  for (const btn of document.querySelectorAll("[data-srcfilter]")) {
    btn.addEventListener("click", () => {
      rawSrcFilter = btn.dataset.srcfilter;
      for (const b of document.querySelectorAll("[data-srcfilter]")) {
        b.classList.toggle("active", b === btn);
      }
      renderRawLogTable();
    });
  }

  window.__TRACE_DEBUG__ = {
    rawEventCount: RAW_EVENTS.length,
    totalMs: TOTAL_MS,
    metrics: () => ({
      totalMs: TOTAL_MS,
      gran: state.gran,
      leftCount: currentLeftSpans.length,
      leftPointCount: currentLeftPoints.length,
      rightCount: RIGHT_SPANS.length,
      overlapCount: overlapsAll.length,
      leftMsSum: currentLeftSpans.reduce((a, b) => a + (b.endMs - b.startMs), 0),
      rightMsSum: RIGHT_SPANS.reduce((a, b) => a + (b.endMs - b.startMs), 0)
    }),
    setScale,
    setGranularity,
    switchView,
    selectId: id => { state.lockedId = id; applySelectionVisuals(); },
    setOrder: ord => { state.order = ord; renderTimeline(); renderOverlapsTable(); renderRawLogTable(); }
  };

  renderTimeline();
  renderOverlapsTable();
  renderRawLogTable();
})();
</script>
</body>
</html>
"""


def _strip_user_request_wrapper(raw: str) -> str:
    m = re.search(r"<USER_REQUEST>\n?(.*?)\n?</USER_REQUEST>", raw, flags=re.DOTALL)
    return m.group(1) if m else raw


def _parse_iso_dt(raw: str) -> datetime:
    s = raw.strip()
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s)


def _format_tool_payload(name: str, args: dict[str, Any]) -> str:
    if name == "search_web":
        return f"query: {args.get('query') or args.get('Query') or ''}"
    if name == "run_command":
        summary = args.get("toolSummary") or ""
        cmd = str(args.get("CommandLine") or "")
        if len(cmd) > 1200:
            cmd = cmd[:1200] + f"\n… [{len(cmd):,} chars total]"
        return f"summary: {summary}\n$ {cmd}" if summary else f"$ {cmd}"
    if name in ("read_file", "view_file"):
        p = args.get("Path") or args.get("TargetFile") or ""
        s, e = args.get("StartLine"), args.get("EndLine")
        rng = f" (lines {s}–{e})" if (s or e) else ""
        return f"Path: {p}{rng}"
    if name == "write_file":
        p = args.get("Path") or args.get("TargetFile") or ""
        c = str(args.get("Content") or "")
        if len(c) > 900:
            c = c[:900] + f"\n… [{len(c):,} chars total]"
        return f"Path: {p}\nContent:\n{c}"
    if name in ("edit_file", "replace_file_content"):
        p = args.get("Path") or args.get("TargetFile") or ""
        t = str(args.get("Target") or args.get("TargetContent") or "")
        r = str(args.get("Replacement") or args.get("ReplacementContent") or "")
        if len(t) > 350:
            t = t[:350] + f"\n… [{len(t):,} chars]"
        if len(r) > 350:
            r = r[:350] + f"\n… [{len(r):,} chars]"
        return f"Path: {p}\n- Target:\n{t}\n+ Replacement:\n{r}"
    if name == "update_steps":
        icons = {"done": "✅", "in_progress": "🔄", "pending": "⬜", "skipped": "⏭️", "failed": "❌"}
        rows = []
        for idx, st in enumerate(args.get("steps") or [], 1):
            if isinstance(st, dict):
                ic = icons.get(str(st.get("status") or "pending").lower(), "⬜")
                rows.append(f"{idx}. {ic} {st.get('title', '')}")
        return "\n".join(rows) if rows else json.dumps(args, ensure_ascii=False, indent=2)
    if name == "exit_plan_mode":
        plan_txt = str(args.get("plan") or "")
        if len(plan_txt) > 4000:
            plan_txt = plan_txt[:4000] + f"\n… [{len(plan_txt):,} chars total]"
        return plan_txt
    return json.dumps(args, ensure_ascii=False, indent=2)


def _short_tool_detail(name: str, args: dict[str, Any]) -> str:
    """Return a concise single-line label for a tool call from its args."""
    raw = ""
    if name == "run_command":
        raw = str(args.get("toolSummary") or args.get("CommandLine") or "")
    elif name in (
        "read_file",
        "view_file",
        "write_file",
        "edit_file",
        "replace_file_content",
        "multi_replace_file_content",
    ):
        p = str(args.get("Path") or args.get("TargetFile") or "").strip().rstrip("/")
        raw = Path(p).name if p else ""
    elif name == "list_dir":
        p = str(args.get("DirectoryPath") or args.get("Path") or "").strip().rstrip("/")
        raw = f"{Path(p).name}/" if p and Path(p).name else p
    elif name == "find_by_name":
        raw = str(args.get("Pattern") or "")
    elif name == "grep_search":
        raw = str(args.get("Query") or "")
    elif name == "search_web":
        raw = str(args.get("query") or args.get("Query") or "")
    elif name == "manage_task":
        raw = str(args.get("Action") or "")
    elif name == "invoke_subagent":
        raw = str(args.get("Role") or args.get("TypeName") or "")
    elif name == "update_steps" and isinstance(args.get("steps"), list):
        valid = [s for s in args["steps"] if isinstance(s, dict)]
        if valid:
            done_cnt = sum(1 for s in valid if str(s.get("status") or "").lower() in ("done", "skipped"))
            raw = f"{done_cnt}/{len(valid)} done"
    collapsed = " ".join(raw.split())
    return _clean_truncate(collapsed, 42) if collapsed else ""


def _clean_truncate(text: str, limit: int) -> str:
    if len(text) <= limit:
        return text
    cut = text[: max(1, limit - 1)]
    for sep in ("\n", " "):
        idx = cut.rfind(sep)
        if idx >= len(cut) // 2:
            cut = cut[:idx]
            break
    return cut.rstrip() + "…"


def _render_status_html(markdown_text: str) -> str:
    """Mirror _TurnStatusUpdater._render_html length/truncation rules."""
    text = markdown_text
    if len(text) > 3900:
        if "\n" in text:
            head, last_line = text.rsplit("\n", 1)
            if last_line.startswith(("→ ", "↳ ")):
                footer = f"\n{last_line}"
                budget = 3900 - len(footer)
                if budget >= 200:
                    text = f"{_clean_truncate(head, budget)}{footer}"
                else:
                    text = _clean_truncate(text, 3900)
            else:
                text = _clean_truncate(text, 3900)
        else:
            text = _clean_truncate(text, 3900)
    return markdown_to_telegram_html(text)


def _parse_trace_lines(trace_path: Path) -> list[tuple[int, dict[str, Any]]]:
    parsed: list[tuple[int, dict[str, Any]]] = []
    with trace_path.open("r", encoding="utf-8", errors="replace") as fh:
        for line_no, raw in enumerate(fh, 1):
            s = raw.strip()
            if not s:
                continue
            try:
                ev = json.loads(s)
            except json.JSONDecodeError:
                continue
            if isinstance(ev, dict) and "event" in ev and "mono" in ev:
                parsed.append((line_no, ev))
    return parsed


def _discover_turns(parsed: list[tuple[int, dict[str, Any]]]) -> list[TurnWindow]:
    turns: list[TurnWindow] = []
    open_by_tid: dict[int | None, TurnWindow] = {}
    status_id_owner: dict[int, TurnWindow] = {}

    def _close_turn(tw: TurnWindow, completed_flag: bool | None = None) -> None:
        if completed_flag is not None:
            tw.completed = completed_flag
        elif tw.seen_turn_end:
            tw.completed = True
        open_by_tid.pop(tw.tid, None)

    for idx, (_line_no, ev) in enumerate(parsed):
        ename = ev.get("event")
        tid = ev.get("tid")

        if ev.get("src") == "bridge" and ename == "user_message_received":
            prev = open_by_tid.get(tid)
            if prev is not None:
                _close_turn(prev, completed_flag=prev.seen_turn_end)
            tw = TurnWindow(
                tid=tid,
                msg_id=ev.get("msg_id"),
                start_idx=idx,
                end_idx=idx,
                start_ts=str(ev.get("ts") or ""),
                end_ts=str(ev.get("ts") or ""),
                start_mono=float(ev["mono"]),
                end_mono=float(ev["mono"]),
                preview=str(ev.get("preview") or ""),
                end_event=str(ename),
                event_count=1,
            )
            turns.append(tw)
            open_by_tid[tid] = tw
            continue

        # Handle status_retired (logged without tid; route via status msg_id)
        if ename == "status_retired":
            mid = ev.get("msg_id")
            owner = status_id_owner.get(mid) if isinstance(mid, int) else None
            if owner is not None:
                owner.end_idx = idx
                owner.end_ts = str(ev.get("ts") or "")
                owner.end_mono = float(ev["mono"])
                owner.end_event = "status_retired"
                owner.event_count += 1
                if owner.seen_turn_end and (
                    owner.replaced_status_id is None
                    or mid == owner.replaced_status_id
                    or mid == owner.active_status_msg_id
                ):
                    _close_turn(owner, completed_flag=True)
            continue

        # Handle acp_stop (logged without tid): do NOT swallow it into completed turns; close any completed post-turn_end turn first
        if ename == "acp_stop":
            for tw_cand in list(open_by_tid.values()):
                if tw_cand.seen_turn_end:
                    _close_turn(tw_cand, completed_flag=True)
            continue

        tw = open_by_tid.get(tid)
        if tw is None:
            continue

        tw.end_idx = idx
        tw.end_ts = str(ev.get("ts") or "")
        tw.end_mono = float(ev["mono"])
        tw.end_event = str(ename or "")
        tw.event_count += 1

        if ev.get("sid") and not tw.sid:
            tw.sid = str(ev["sid"])

        if ename == "status_sent":
            mid = ev.get("msg_id")
            if isinstance(mid, int):
                tw.status_msg_ids.add(mid)
                tw.active_status_msg_id = mid
                status_id_owner[mid] = tw
        elif ename == "status_reset_below_mid_turn":
            mid = ev.get("new_msg_id")
            if isinstance(mid, int):
                tw.status_msg_ids.add(mid)
                tw.active_status_msg_id = mid
                status_id_owner[mid] = tw
        elif ename == "turn_end":
            tw.seen_turn_end = True
        elif ename == "final_send":
            tw.seen_final_send = True
            rep = ev.get("replaced_status_id")
            if isinstance(rep, int):
                tw.replaced_status_id = rep
        elif ename in ("unknown_command", "quota_hold_entered"):
            _close_turn(tw, completed_flag=False)

    # Mark any dangling turn that saw turn_end as completed
    for tw in list(open_by_tid.values()):
        if tw.seen_turn_end:
            _close_turn(tw, completed_flag=True)

    return turns


def _extract_turn_events(
    parsed: list[tuple[int, dict[str, Any]]],
    tw: TurnWindow,
) -> tuple[list[dict[str, Any]], int, int]:
    """Slice raw events for one turn while filtering unrelated concurrent topics cleanly."""
    sub = parsed[tw.start_idx : tw.end_idx + 1]
    start_line = sub[0][0]
    end_line = sub[-1][0]

    # Collect status msg_ids and session_setup windows belonging to this turn
    turn_tid = tw.tid
    status_ids: set[int] = set()
    for _ln, ev in sub:
        if ev.get("tid") == turn_tid:
            if ev.get("event") == "status_sent" and isinstance(ev.get("msg_id"), int):
                status_ids.add(ev["msg_id"])
            elif ev.get("event") == "status_reset_below_mid_turn" and isinstance(ev.get("new_msg_id"), int):
                status_ids.add(ev["new_msg_id"])

    in_own_setup = False
    events: list[dict[str, Any]] = []
    for line_no, raw_ev in sub:
        ev = dict(raw_ev)
        ev["line_no"] = line_no
        etid = ev.get("tid")
        ename = ev.get("event")

        if etid == turn_tid:
            if ename == "session_setup_begin":
                in_own_setup = True
            elif ename == "session_setup_ready":
                in_own_setup = False
            events.append(ev)
        elif ename in ("acp_start_begin", "acp_start_ready") and in_own_setup:
            events.append(ev)
        elif ename == "status_retired" and ev.get("msg_id") in status_ids:
            events.append(ev)

    return events, start_line, end_line


@dataclass
class _TranscriptData:
    user_prompt: str | None
    thinking_all: str
    tool_queue: list[dict[str, Any]]
    content_parts: list[str]
    planner_tool_turns: list[dict[str, Any]]
    system_messages: list[str]


def _load_transcript_data(
    sid: str | None,
    events: list[dict[str, Any]],
    brain_dir: Path,
) -> _TranscriptData:
    """Locate matching USER_INPUT + subsequent PLANNER_RESPONSE entries in transcript_full.jsonl."""
    if not sid:
        return _TranscriptData(None, "", [], [], [], [])
    tpath = brain_dir / sid / ".system_generated" / "logs" / "transcript_full.jsonl"
    if not tpath.exists():
        tpath = brain_dir / sid / ".system_generated" / "logs" / "transcript.jsonl"
    if not tpath.exists():
        return _TranscriptData(None, "", [], [], [], [])

    entries: list[dict[str, Any]] = []
    with tpath.open("r", encoding="utf-8", errors="replace") as fh:
        for line in fh:
            s = line.strip()
            if not s:
                continue
            try:
                obj = json.loads(s)
            except json.JSONDecodeError:
                continue
            if isinstance(obj, dict):
                entries.append(obj)

    first_ev = events[0]
    target_chars = first_ev.get("chars")
    target_preview = str(first_ev.get("preview") or "")
    trace_start_dt = _parse_iso_dt(str(first_ev["ts"]))

    best_idx: int | None = None
    best_delta_s = float("inf")
    for idx, entry in enumerate(entries):
        if entry.get("type") != "USER_INPUT":
            continue
        raw_content = str(entry.get("content") or "")
        prompt_cand = _strip_user_request_wrapper(raw_content)
        if isinstance(target_chars, int) and len(prompt_cand) != target_chars:
            if preview_text(prompt_cand, 100) != target_preview:
                continue
        elif preview_text(prompt_cand, 100) != target_preview:
            continue
        delta_s = float("inf")
        if entry.get("created_at"):
            try:
                delta_s = abs((_parse_iso_dt(str(entry["created_at"])) - trace_start_dt).total_seconds())
            except Exception:
                pass
        if delta_s < best_delta_s or (best_idx is None and delta_s == float("inf")):
            best_idx = idx
            best_delta_s = delta_s

    if best_idx is None:
        return _TranscriptData(None, "", [], [], [], [])

    user_prompt = _strip_user_request_wrapper(str(entries[best_idx].get("content") or ""))
    thinking_parts: list[str] = []
    tool_queue: list[dict[str, Any]] = []
    content_parts: list[str] = []
    planner_tool_turns: list[dict[str, Any]] = []
    system_messages: list[str] = []

    for entry in entries[best_idx + 1 :]:
        etype = entry.get("type")
        if etype == "USER_INPUT":
            break
        if etype == "SYSTEM_MESSAGE":
            system_messages.append(str(entry.get("content") or ""))
            continue
        if etype != "PLANNER_RESPONSE":
            continue
        thinking_txt = str(entry.get("thinking") or "")
        if thinking_txt:
            thinking_parts.append(thinking_txt)
        tool_names_in_entry: list[str] = []
        for tc in entry.get("tool_calls") or []:
            if isinstance(tc, dict):
                raw_args = tc.get("args") or {}
                args = (
                    {k: _decode_transcript_arg(v) for k, v in raw_args.items()}
                    if isinstance(raw_args, dict)
                    else {}
                )
                tname = str(tc.get("name") or "")
                tool_queue.append({"name": tname, "args": args})
                tool_names_in_entry.append(tname)
        has_content = bool(entry.get("content"))
        if has_content:
            content_parts.append(str(entry["content"]))
        if tool_names_in_entry or not has_content:
            planner_tool_turns.append({"thinking": thinking_txt, "tools": tool_names_in_entry})

    return _TranscriptData(
        user_prompt=user_prompt,
        thinking_all="".join(thinking_parts),
        tool_queue=tool_queue,
        content_parts=content_parts,
        planner_tool_turns=planner_tool_turns,
        system_messages=system_messages,
    )


def _detect_trace_arrow(events: list[dict[str, Any]]) -> str:
    for ev in events:
        if ev.get("event") in ("status_progress", "status_sent", "status_edited"):
            p = str(ev.get("preview") or "")
            if "↳" in p:
                return "↳"
            if "→" in p:
                return "→"
    return "→"


def _normalize_arrow(text: str, arrow: str) -> str:
    return _ARROW_RE.sub(rf"\1{arrow} ", text)


def _enrich_events(
    events: list[dict[str, Any]],
    *,
    sid: str | None,
    brain_dir: Path,
    use_transcript: bool,
) -> bool:
    tdata = (
        _load_transcript_data(sid, events, brain_dir)
        if use_transcript
        else _TranscriptData(None, "", [], [], [], [])
    )
    user_prompt = tdata.user_prompt
    thinking_all = tdata.thinking_all
    tool_queue = tdata.tool_queue
    content_parts = tdata.content_parts
    planner_tool_turns = tdata.planner_tool_turns
    system_messages = tdata.system_messages

    transcript_ok = user_prompt is not None
    all_content = "".join(content_parts)
    final_content = content_parts[-1] if content_parts else ""
    trace_arrow = _detect_trace_arrow(events)

    base_candidates = [
        "⏳ 🧠 Thinking...",
        "⏳ 🚀 Starting agy service...",
        "⏳ 🔄 Resuming...",
        "⏳ 🗜 Compacting conversation...",
        "⏳ 🔄 Resuming compaction...",
        "⏳ 📋 Preparing plan...",
        "⏳ 📋 Plan ready — starting execution...",
        "⏳ Working...",
    ]
    for ev in events:
        if ev.get("event") == "prompt_dispatch" and ev.get("thinking_status"):
            base_candidates.append(f"⏳ {ev['thinking_status']}")

    tracker = TurnProgressTracker()
    tq_idx = 0
    th_pos = 0
    msg_pos = 0
    th_broken = False
    msg_broken = False
    active_by_tid: dict[str, dict[str, Any]] = {}

    # CLI stream enrichment state
    cli_tool_seq = 0
    open_cli_tools: dict[str, list[dict[str, Any]]] = {}
    cli_resp_chunk_idx = 0
    pr_idx = 0
    sys_msg_idx = 0
    cli_terminal_states = {"DONE", "FAILED", "ERROR", "CANCELLED"}

    def _match_next_tool_from_queue(tname: str) -> dict[str, Any] | None:
        nonlocal tq_idx
        for search_i in range(tq_idx, min(len(tool_queue), tq_idx + 4)):
            if tool_queue[search_i]["name"] == tname:
                tq_idx = search_i + 1
                return tool_queue[search_i]
        return None

    status_candidates: list[str] = list(base_candidates)
    queued_items: list[dict[str, Any]] = []
    last_delivered_q_pos = -1

    # Legacy status tracking (for traces using apply_now / throttled / status_delayed_flush)
    is_legacy = any(
        ev.get("event") == "status_delayed_flush"
        or (ev.get("event") == "status_progress" and ev.get("action") in ("apply_now", "throttled"))
        for ev in events
    )
    legacy_latest = base_candidates[0]
    legacy_in_flight = legacy_latest

    def _add_candidate(st: str | None) -> str | None:
        nonlocal legacy_latest
        if not st:
            return None
        full = _normalize_arrow(f"⏳ {st}", trace_arrow)
        status_candidates.append(full)
        legacy_latest = full
        return full

    for ev_idx, ev in enumerate(events):
        ename = ev["event"]
        uk = ev.get("update_kind")
        ln = ev["line_no"]

        if ename == "user_message_received":
            if user_prompt is not None:
                ev["full_text"] = user_prompt
            continue

        if uk == "agent_thought_chunk":
            if thinking_all and not th_broken:
                chunk = thinking_all[th_pos : th_pos + ev["chars"]]
                if len(chunk) == ev["chars"] and preview_text(chunk, 80) == ev.get("preview"):
                    th_pos += ev["chars"]
                    ev["full_text"] = chunk
                else:
                    th_broken = True
                    print(
                        f"Warning: thought chunk preview mismatch at line {ln}; falling back to trace preview.",
                        file=sys.stderr,
                    )
            _add_candidate(tracker.on_thought_chunk("x"))
            continue

        if uk == "agent_message_chunk":
            if all_content and not msg_broken:
                chunk = all_content[msg_pos : msg_pos + ev["chars"]]
                if len(chunk) == ev["chars"] and preview_text(chunk, 100) == ev.get("preview"):
                    msg_pos += ev["chars"]
                    ev["full_text"] = chunk
                else:
                    msg_broken = True
                    print(
                        f"Warning: message chunk preview mismatch at line {ln}; falling back to trace preview.",
                        file=sys.stderr,
                    )
            if ev.get("chunk_idx") == 1:
                _add_candidate(tracker.on_text_delta("x"))
            continue

        if ename == "mid_turn_flush":
            tracker.pop_mid_turn_text()
            cli_resp_chunk_idx = 0
            continue

        if uk == "tool_call":
            tname = str(ev.get("tool") or "")
            matched_tc = _match_next_tool_from_queue(tname)
            if matched_tc is not None:
                active_by_tid[ev["tool_id"]] = matched_tc
                ev["full_text"] = _format_tool_payload(matched_tc["name"], matched_tc["args"])
                detail = _short_tool_detail(matched_tc["name"], matched_tc["args"])
                if detail:
                    ev["tool_detail"] = detail
                step = {
                    "tool_name": matched_tc["name"],
                    "tool_info": {"name": matched_tc["name"], "parameters": matched_tc["args"]},
                }
                _add_candidate(
                    tracker.on_tool_event(
                        step,
                        tool_name=matched_tc["name"],
                        args=matched_tc["args"],
                        tool_id=ev["tool_id"],
                        is_done=False,
                    )
                )
            else:
                # Fallback even without transcript tool args
                stub = {"name": tname, "args": {}}
                active_by_tid[ev["tool_id"]] = stub
                _add_candidate(
                    tracker.on_tool_event(
                        {"tool_name": tname, "tool_info": {"parameters": {}}},
                        tool_name=tname,
                        args={},
                        tool_id=ev["tool_id"],
                        is_done=False,
                    )
                )
            if ev.get("tool") == "exit_plan_mode":
                status_candidates.append("⏳ 📋 Plan ready — starting execution...")
            continue

        if uk == "tool_call_update":
            tc = active_by_tid.get(ev.get("tool_id") or "")
            tname = tc["name"] if tc else str(ev.get("tool") or "")
            targs = tc["args"] if tc else {}
            step = {"tool_name": tname, "tool_info": {"name": tname, "parameters": targs}}
            _add_candidate(
                tracker.on_tool_event(
                    step,
                    tool_name=tname,
                    args=targs,
                    tool_id=ev.get("tool_id") or "",
                    is_done=True,
                    is_failed=(ev.get("status") == "failed"),
                )
            )
            continue

        if ename == "cli_step_update":
            st = ev.get("step_type")
            state = str(ev.get("state") or "").upper()
            if st == "tool":
                cli_resp_chunk_idx = 0
                tname = str(ev.get("tool") or "")
                if state not in cli_terminal_states:
                    matched_tc = _match_next_tool_from_queue(tname)
                    cli_tool_seq += 1
                    tid_str = f"cli-tool-{cli_tool_seq}"
                    ev["tool_id"] = tid_str
                    ev["cli_tool_phase"] = "start"
                    tc_entry = matched_tc if matched_tc is not None else {"name": tname, "args": {}}
                    if matched_tc is not None:
                        ev["full_text"] = _format_tool_payload(matched_tc["name"], matched_tc["args"])
                        detail = _short_tool_detail(matched_tc["name"], matched_tc["args"])
                        if detail:
                            ev["tool_detail"] = detail
                    open_cli_tools.setdefault(tname, []).append({"tool_id": tid_str, "tc": tc_entry})
                    step = {
                        "tool_name": tname,
                        "tool_info": {"name": tname, "parameters": tc_entry["args"]},
                    }
                    _add_candidate(
                        tracker.on_tool_event(
                            step,
                            tool_name=tname,
                            args=tc_entry["args"],
                            tool_id=tid_str,
                            is_done=False,
                            extra_params=tc_entry["args"],
                        )
                    )
                    if tname == "exit_plan_mode":
                        status_candidates.append("⏳ 📋 Plan ready — starting execution...")
                else:
                    q = open_cli_tools.get(tname)
                    if q:
                        opened = q.pop(0)
                        tid_str = opened["tool_id"]
                        tc_entry = opened["tc"]
                        ev["tool_id"] = tid_str
                        ev["cli_tool_phase"] = "end"
                    else:
                        matched_tc = _match_next_tool_from_queue(tname)
                        cli_tool_seq += 1
                        tid_str = f"cli-tool-{cli_tool_seq}"
                        tc_entry = matched_tc if matched_tc is not None else {"name": tname, "args": {}}
                        ev["tool_id"] = tid_str
                        ev["cli_tool_phase"] = "point"
                        if matched_tc is not None:
                            ev["full_text"] = _format_tool_payload(matched_tc["name"], matched_tc["args"])
                            detail = _short_tool_detail(matched_tc["name"], matched_tc["args"])
                            if detail:
                                ev["tool_detail"] = detail
                    step = {
                        "tool_name": tname,
                        "tool_info": {"name": tname, "parameters": tc_entry["args"]},
                    }
                    _add_candidate(
                        tracker.on_tool_event(
                            step,
                            tool_name=tname,
                            args=tc_entry["args"],
                            tool_id=tid_str,
                            is_done=True,
                            is_failed=(state in ("FAILED", "ERROR")),
                            extra_params=tc_entry["args"],
                        )
                    )
                continue

            if st == "agent_response":
                delta_chars = ev.get("chars")
                if isinstance(delta_chars, int) and delta_chars > 0:
                    cli_resp_chunk_idx += 1
                    ev["chunk_idx"] = cli_resp_chunk_idx
                    if all_content and not msg_broken:
                        n = delta_chars
                        if msg_pos + n <= len(all_content):
                            ev["full_text"] = all_content[msg_pos : msg_pos + n]
                            msg_pos += n
                        elif msg_pos < len(all_content) and (msg_pos + n) - len(all_content) <= 4:
                            ev["full_text"] = all_content[msg_pos:]
                            msg_pos = len(all_content)
                        else:
                            msg_broken = True
                    if cli_resp_chunk_idx == 1:
                        _add_candidate(tracker.on_text_delta("x"))
                else:
                    cli_resp_chunk_idx = 0
                    next_tool: str | None = None
                    for nxt in events[ev_idx + 1 :]:
                        nxt_ename = nxt.get("event")
                        if nxt_ename == "cli_result":
                            break
                        if nxt_ename == "cli_step_update":
                            nxt_st = nxt.get("step_type")
                            if nxt_st == "agent_response":
                                break
                            if nxt_st == "tool":
                                next_tool = nxt.get("tool")
                                break
                    matched_pr: dict[str, Any] | None = None
                    if next_tool is not None:
                        for search_i in range(pr_idx, min(len(planner_tool_turns), pr_idx + 3)):
                            tools_list = planner_tool_turns[search_i].get("tools") or []
                            if tools_list and tools_list[0] == next_tool:
                                matched_pr = planner_tool_turns[search_i]
                                pr_idx = search_i + 1
                                break
                    elif pr_idx < len(planner_tool_turns):
                        matched_pr = planner_tool_turns[pr_idx]
                        pr_idx += 1
                    if matched_pr is not None and matched_pr.get("thinking"):
                        th_txt = str(matched_pr["thinking"])
                        ev["full_text"] = th_txt
                        ev["thought_chars"] = len(th_txt)
                continue

            if st == "user_input":
                if user_prompt is not None:
                    ev["full_text"] = user_prompt
                continue

            if st == "system_message":
                if sys_msg_idx < len(system_messages):
                    sm = system_messages[sys_msg_idx]
                    sys_msg_idx += 1
                    if len(sm) > 4000:
                        sm = sm[:4000] + f"\n… [{len(sm):,} chars total]"
                    ev["full_text"] = sm
                continue

            if st == "subagent":
                cli_resp_chunk_idx = 0
                _add_candidate(tracker.on_subagent([]))
                continue

            continue

        if ename == "status_reset_below_mid_turn":
            st_txt = str(ev.get("text") or "⏳ Working...")
            status_candidates.append(st_txt)
            legacy_latest = st_txt
            legacy_in_flight = st_txt
            ev["full_text"] = st_txt
            continue

        if ename == "status_progress":
            matched_cand = next(
                (c for c in reversed(status_candidates) if preview_text(c, 100) == ev.get("preview")),
                None,
            )
            if matched_cand is not None:
                ev["full_text"] = matched_cand
            else:
                ev["full_text"] = str(ev.get("preview") or "")

            act = ev.get("action")
            if is_legacy:
                if act == "apply_now":
                    legacy_in_flight = ev["full_text"]
                    queued_items.append(
                        {
                            "line_no": ln,
                            "mono": ev["mono"],
                            "full_text": ev["full_text"],
                            "html_chars": len(_render_status_html(ev["full_text"])),
                            "throttled_flag": False,
                        }
                    )
            elif act == "queued":
                queued_items.append(
                    {
                        "line_no": ln,
                        "mono": ev["mono"],
                        "full_text": ev["full_text"],
                        "html_chars": len(_render_status_html(ev["full_text"])),
                        "throttled_flag": False,
                    }
                )
            continue

        if ename == "status_delayed_flush":
            matched_cand = next(
                (c for c in reversed(status_candidates) if preview_text(c, 100) == ev.get("preview")),
                legacy_latest,
            )
            legacy_in_flight = matched_cand
            ev["full_text"] = matched_cand
            queued_items.append(
                {
                    "line_no": ln,
                    "mono": ev["mono"],
                    "full_text": matched_cand,
                    "html_chars": len(_render_status_html(matched_cand)),
                    "throttled_flag": True,
                }
            )
            continue

        if ename in ("status_sent", "status_edited"):
            match_pos = None
            for q_pos in range(len(queued_items) - 1, last_delivered_q_pos, -1):
                item = queued_items[q_pos]
                if preview_text(item["full_text"], 100) == ev.get("preview") and (
                    ev.get("chars") is None or item["html_chars"] == ev["chars"]
                ):
                    match_pos = q_pos
                    break
            if match_pos is None:
                # Fallback scan across all candidates (e.g. cold_start without status_progress)
                cand_match = next(
                    (
                        c
                        for c in reversed(status_candidates)
                        if preview_text(c, 100) == ev.get("preview")
                        and (ev.get("chars") is None or len(_render_status_html(c)) == ev["chars"])
                    ),
                    None,
                )
                ev["full_text"] = cand_match if cand_match is not None else str(ev.get("preview") or "")
                ev["coalesced_count"] = 1
                ev["lag_ms"] = 0
                ev["first_queued_lag_ms"] = 0
                ev["is_throttled"] = False
            else:
                item = queued_items[match_pos]
                unconsumed = queued_items[last_delivered_q_pos + 1 : match_pos + 1]
                ev["full_text"] = item["full_text"]
                ev["trigger_line"] = item["line_no"]
                ev["lag_ms"] = round((ev["mono"] - item["mono"]) * 1000)
                ev["coalesced_count"] = len(unconsumed)
                ev["first_queued_lag_ms"] = round((ev["mono"] - unconsumed[0]["mono"]) * 1000)
                ev["is_throttled"] = bool(
                    ename == "status_edited"
                    and (
                        item.get("throttled_flag")
                        or len(unconsumed) > 1
                        or ev["first_queued_lag_ms"] > 600
                    )
                )
                last_delivered_q_pos = match_pos
            continue

        if ename == "final_send":
            if final_content and len(markdown_to_telegram_html(final_content)) == ev.get("chars"):
                ev["full_text"] = final_content
            elif all_content and len(markdown_to_telegram_html(all_content)) == ev.get("chars"):
                ev["full_text"] = all_content
            else:
                ev["full_text"] = str(ev.get("preview") or "")

    return transcript_ok


def _default_out_path(start_ts: str, msg_id: int | None) -> Path:
    hhmm = "trace"
    m = re.search(r"T(\d{2}):(\d{2})", start_ts)
    if m:
        hhmm = f"{m.group(1)}{m.group(2)}"
    suffix = f"-{hhmm}" if hhmm != "trace" else (f"-msg{msg_id}" if msg_id else "")
    return DEFAULT_OUT_DIR / f"agy-telegram-trace-timeline{suffix}.html"


def _print_turns(turns: list[TurnWindow]) -> None:
    print(f"Discovered {len(turns)} turn(s) in trace:")
    for tw in turns[-20:]:
        dur = max(0.0, tw.end_mono - tw.start_mono)
        status = "DONE" if tw.completed else f"OPEN/{tw.end_event}"
        ts_short = tw.start_ts[11:19] if len(tw.start_ts) >= 19 else tw.start_ts
        date_short = tw.start_ts[:10]
        print(
            f"  msg_id={str(tw.msg_id):<5} tid={str(tw.tid):<3} {date_short} {ts_short} "
            f"dur={dur:6.2f}s evs={tw.event_count:<4} [{status:<18}] {tw.preview[:65]!r}"
        )


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(
        description="Generate a standalone interactive agy-vs-Telegram trace timeline HTML.",
    )
    p.add_argument("--trace", type=Path, default=DEFAULT_TRACE_PATH, help="Path to trace.jsonl")
    p.add_argument("--brain-dir", type=Path, default=DEFAULT_BRAIN_DIR, help="Path to antigravity brain directory")
    sel = p.add_mutually_exclusive_group()
    sel.add_argument("--latest", action="store_true", help="Use latest completed turn (default)")
    sel.add_argument("--turn-msg-id", type=int, help="Select turn by Telegram user msg_id")
    sel.add_argument("--lines", help="Explicit 1-based inclusive trace line range START:END")
    p.add_argument("--topic", type=int, help="Optional topic thread_id filter for --latest / --list")
    p.add_argument("--list", action="store_true", help="List recent discovered turns and exit")
    p.add_argument("--out", type=Path, help="Output HTML path")
    p.add_argument("--no-transcript", action="store_true", help="Skip transcript_full.jsonl enrichment")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_arg_parser().parse_args(argv)
    if not args.trace.exists():
        print(f"Error: trace file not found: {args.trace}", file=sys.stderr)
        return 1

    parsed = _parse_trace_lines(args.trace)
    if not parsed:
        print(f"Error: no valid JSON trace events in {args.trace}", file=sys.stderr)
        return 1

    turns = _discover_turns(parsed)
    if args.topic is not None:
        turns_filtered = [t for t in turns if t.tid == args.topic]
    else:
        turns_filtered = turns

    if args.list:
        _print_turns(turns_filtered)
        return 0

    selected_tw: TurnWindow | None = None
    if args.lines:
        m = re.fullmatch(r"(\d+):(\d+)", args.lines.strip())
        if not m:
            print("Error: --lines must be formatted as START:END (1-based inclusive)", file=sys.stderr)
            return 2
        s_line, e_line = int(m.group(1)), int(m.group(2))
        sub = [(ln, ev) for ln, ev in parsed if s_line <= ln <= e_line]
        if not sub:
            print(f"Error: no trace events found in lines {s_line}:{e_line}", file=sys.stderr)
            return 1
        events = []
        for ln, raw_ev in sub:
            ev = dict(raw_ev)
            ev["line_no"] = ln
            events.append(ev)
        start_line, end_line = sub[0][0], sub[-1][0]
        sid = next((str(e["sid"]) for e in events if e.get("sid")), None)
        msg_id = events[0].get("msg_id")
        start_ts = str(events[0].get("ts") or "")
    else:
        if args.turn_msg_id is not None:
            matches = [t for t in turns_filtered if t.msg_id == args.turn_msg_id]
            if not matches:
                print(f"Error: turn with msg_id={args.turn_msg_id} not found.", file=sys.stderr)
                return 1
            selected_tw = matches[-1]
        else:
            completed = [t for t in turns_filtered if t.completed]
            if not completed:
                print("Error: no completed turns found in trace.", file=sys.stderr)
                return 1
            selected_tw = completed[-1]

        events, start_line, end_line = _extract_turn_events(parsed, selected_tw)
        sid = selected_tw.sid or next((str(e["sid"]) for e in events if e.get("sid")), None)
        msg_id = selected_tw.msg_id
        start_ts = selected_tw.start_ts

    transcript_used = _enrich_events(
        events,
        sid=sid,
        brain_dir=args.brain_dir,
        use_transcript=not args.no_transcript,
    )

    out_path = args.out or _default_out_path(start_ts, msg_id)
    out_path.parent.mkdir(parents=True, exist_ok=True)

    end_ts = str(events[-1].get("ts") or "")
    t_start_clock = start_ts[11:19] if len(start_ts) >= 19 else start_ts
    t_end_clock = end_ts[11:19] if len(end_ts) >= 19 else end_ts
    acp_cnt = sum(1 for e in events if e.get("src") == "acp")
    cli_cnt = sum(1 for e in events if e.get("src") == "cli")
    stream_label = (
        "CLI Stream"
        if (cli_cnt > 0 and acp_cnt == 0)
        else ("ACP/CLI Stream" if cli_cnt > 0 else "ACP Stream")
    )
    page_title = f"agy {stream_label} & Telegram Message Trace Timeline ({t_start_clock}–{t_end_clock})"

    meta = {
        "trace_file": args.trace.name,
        "trace_path": str(args.trace),
        "start_line": start_line,
        "end_line": end_line,
        "sid": sid,
        "transcript_used": transcript_used,
    }

    safe_events = json.dumps(events, ensure_ascii=False).replace("<", "\\u003c")
    safe_meta = json.dumps(meta, ensure_ascii=False).replace("<", "\\u003c")
    html = (
        HTML_TEMPLATE.replace("__PAGE_TITLE__", page_title)
        .replace("__RAW_EVENTS_JSON__", safe_events)
        .replace("__META_JSON__", safe_meta)
        .replace("__START_LINE__", str(start_line))
    )
    out_path.write_text(html, encoding="utf-8")

    tools_cnt = sum(
        1
        for e in events
        if e.get("update_kind") == "tool_call"
        or (
            e.get("event") == "cli_step_update"
            and e.get("step_type") == "tool"
            and e.get("cli_tool_phase") in ("start", "point")
        )
    )
    tg_cnt = sum(1 for e in events if e.get("event") in ("status_sent", "status_edited"))
    th_cnt = sum(
        1
        for e in events
        if e.get("update_kind") == "agent_thought_chunk"
        or (
            e.get("event") == "cli_step_update"
            and e.get("step_type") == "agent_response"
            and (e.get("thought_chars") or 0) > 0
        )
    )
    msg_cnt = sum(
        1
        for e in events
        if e.get("update_kind") == "agent_message_chunk"
        or (
            e.get("event") == "cli_step_update"
            and e.get("step_type") == "agent_response"
            and (e.get("chars") or 0) > 0
        )
    )
    dur_s = max(0.0, float(events[-1]["mono"]) - float(events[0]["mono"]))
    print(
        f"Wrote {out_path} ({len(html)} chars, {len(events)} events, lines {start_line}–{end_line}, "
        f"{dur_s:.3f}s; msg_id={msg_id}, tools={tools_cnt}, tg={tg_cnt}, thoughts={th_cnt}, msgs={msg_cnt}, "
        f"transcript={'yes' if transcript_used else 'no'})"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
