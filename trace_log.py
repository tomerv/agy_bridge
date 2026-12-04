"""Lightweight rotating JSONL trace logger for bridge & stream diagnostics."""

from __future__ import annotations

import json
import logging
import logging.handlers
import os
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Any


def preview_text(text: str, limit: int = 120) -> str:
    """Collapse whitespace and cleanly truncate text for trace previews."""
    collapsed = " ".join(str(text).split())
    if len(collapsed) <= limit:
        return collapsed
    return collapsed[: max(0, limit - 1)].rstrip() + "…"


class TraceLogger:
    """Thread-safe rotating JSONL event writer with millisecond wall timestamps."""

    def __init__(
        self,
        path: Path | str | None,
        *,
        max_bytes: int = 10 * 1024 * 1024,
        backup_count: int = 3,
    ) -> None:
        self.path: Path | None = Path(path) if path is not None else None
        self.enabled: bool = self.path is not None
        self._lock = threading.Lock()
        self._handler: logging.handlers.RotatingFileHandler | None = None
        self._logger: logging.Logger | None = None

        if self.path is not None:
            self.path.parent.mkdir(parents=True, exist_ok=True)
            try:
                self.path.touch(exist_ok=True)
                os.chmod(self.path, 0o600)
            except OSError:
                pass
            handler = logging.handlers.RotatingFileHandler(
                str(self.path),
                maxBytes=max_bytes,
                backupCount=backup_count,
                encoding="utf-8",
            )
            handler.setFormatter(logging.Formatter("%(message)s"))
            logger = logging.getLogger(f"agy-bridge.trace.{id(self)}")
            logger.setLevel(logging.INFO)
            logger.propagate = False
            for existing in list(logger.handlers):
                logger.removeHandler(existing)
            logger.addHandler(handler)
            self._handler = handler
            self._logger = logger

    def log(
        self,
        src: str,
        event: str,
        *,
        tid: int | None = None,
        sid: str | None = None,
        **fields: Any,
    ) -> None:
        """Append one structured JSONL event if tracing is enabled."""
        if not self.enabled:
            return
        rec: dict[str, Any] = {
            "ts": datetime.now().astimezone().isoformat(timespec="milliseconds"),
            "mono": round(time.monotonic(), 4),
            "src": src,
            "event": event,
        }
        if tid is not None:
            rec["tid"] = tid
        if sid is not None:
            rec["sid"] = sid
        for k, v in fields.items():
            if v is not None:
                rec[k] = v
        line = json.dumps(rec, ensure_ascii=False, default=str)
        with self._lock:
            if self._logger is None or self._handler is None:
                return
            try:
                self._logger.info(line)
                self._handler.flush()
            except Exception:
                pass

    def close(self) -> None:
        """Flush and close the underlying rotating file handler."""
        with self._lock:
            self.enabled = False
            if self._logger is not None and self._handler is not None:
                try:
                    self._handler.flush()
                    self._handler.close()
                except Exception:
                    pass
                self._logger.removeHandler(self._handler)
            self._handler = None
            self._logger = None
