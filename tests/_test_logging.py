"""Configure test logging so expected WARNING logs don't hit lastResort while ERROR+ still surfaces."""

from __future__ import annotations

import logging
import sys


def configure_test_logging() -> None:
    logger = logging.getLogger("agy-bridge")
    if any(getattr(h, "_agy_test_handler", False) for h in logger.handlers):
        return
    handler = logging.StreamHandler(sys.stderr)
    handler.setLevel(logging.ERROR)
    handler.setFormatter(logging.Formatter("[%(levelname)s] %(name)s: %(message)s"))
    handler._agy_test_handler = True  # type: ignore[attr-defined]
    logger.addHandler(handler)
