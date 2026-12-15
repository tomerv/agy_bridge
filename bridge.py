#!/usr/bin/env python3
"""Entrypoint for the Antigravity Telegram Forum Bridge daemon."""

from __future__ import annotations

from agy_bridge.core.app import main

if __name__ == "__main__":
    raise SystemExit(main())
