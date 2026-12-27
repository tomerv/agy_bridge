"""Per-topic workspace provisioning, shared AGENTS.md linking, inbox staging, and outbox diffing."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator
from pathlib import Path

GENERAL_THREAD_ID = 1


def default_topic_label(thread_id: int) -> str:
    """Return the canonical fallback label for a Telegram forum topic ID."""
    tid = WorkspaceManager.normalize_thread_id(thread_id)
    return "General" if tid == GENERAL_THREAD_ID else f"Topic {tid}"


def resolve_topic_label(thread_id: int, label: str | None = None) -> str:
    """Return a trimmed topic label, falling back to `default_topic_label`."""
    clean = label.strip() if isinstance(label, str) else ""
    return clean or default_topic_label(thread_id)

_SAFE_NAME_RE = re.compile(r"[^A-Za-z0-9._-]+")
_AGENTS_TEMPLATE_PATH = Path(__file__).resolve().parents[2] / "AGENTS.template.md"

_MEMORY_TEMPLATE = """# Memory

Persistent working memory maintained by this topic's agent across conversations.

## Key Context

- (Add enduring project paths, constraints, and goals here.)

## Ongoing Tasks

- (Track active multi-step work and open follow-ups here.)

## Preferences & Decisions

- (Record user preferences and architectural decisions here.)
"""


class WorkspaceManager:
    """Manages isolated per-topic workspace directories and shared AGENTS.md."""

    def __init__(self, root_dir: str | Path) -> None:
        self.root_dir = Path(root_dir)
        self.root_dir.mkdir(parents=True, exist_ok=True)

    @staticmethod
    def normalize_thread_id(raw_thread_id: int | str | None) -> int:
        if raw_thread_id in (None, "", 0, "0", 1, "1", "general", "General"):
            return GENERAL_THREAD_ID
        return int(raw_thread_id)

    def workspace_for_thread(self, thread_id: int) -> Path:
        tid = self.normalize_thread_id(thread_id)
        if tid == GENERAL_THREAD_ID:
            return self.root_dir / "general"
        return self.root_dir / f"topic_{tid}"

    def thread_id_from_cwd(self, cwd: str | Path) -> int | None:
        try:
            cwd_resolved = Path(cwd).resolve()
            root_resolved = self.root_dir.resolve()
        except OSError:
            return None
        if cwd_resolved == root_resolved:
            return None
        try:
            rel = cwd_resolved.relative_to(root_resolved)
        except ValueError:
            return None
        if not rel.parts:
            return None
        top = rel.parts[0]
        if top == "general":
            return GENERAL_THREAD_ID
        if top.startswith("topic_"):
            suffix = top[len("topic_") :]
            if suffix.isdigit():
                return int(suffix)
        return None

    def ensure_shared_agents_md(self) -> Path:
        shared_agents = self.root_dir / "AGENTS.md"
        if not shared_agents.exists():
            content = (
                _AGENTS_TEMPLATE_PATH.read_text(encoding="utf-8")
                if _AGENTS_TEMPLATE_PATH.is_file()
                else "# Workspace Agent Instructions\n"
            )
            shared_agents.write_text(content, encoding="utf-8")
        return shared_agents

    def ensure_workspace(self, thread_id: int, label: str | None = None) -> Path:
        self.ensure_shared_agents_md()
        tid = self.normalize_thread_id(thread_id)
        ws = self.workspace_for_thread(tid)
        ws.mkdir(parents=True, exist_ok=True)
        (ws / "inbox").mkdir(exist_ok=True)
        (ws / "outbox").mkdir(exist_ok=True)

        agents_file = ws / "AGENTS.md"
        if not agents_file.exists() and not agents_file.is_symlink():
            agents_file.symlink_to("../AGENTS.md")

        memory_file = ws / "MEMORY.md"
        if not memory_file.exists():
            memory_file.write_text(_MEMORY_TEMPLATE, encoding="utf-8")

        return ws

    @staticmethod
    def sanitize_filename(filename: str) -> str:
        base = os.path.basename(filename.strip()) or "upload.bin"
        cleaned = _SAFE_NAME_RE.sub("_", base).lstrip(".")
        return cleaned or "upload.bin"

    def save_inbox_file(self, workspace: Path, filename: str, data: bytes) -> Path:
        inbox = workspace / "inbox"
        inbox.mkdir(parents=True, exist_ok=True)
        safe = self.sanitize_filename(filename)
        stem, ext = os.path.splitext(safe)
        candidate = inbox / safe
        counter = 1
        while candidate.exists():
            candidate = inbox / f"{stem}_{counter}{ext}"
            counter += 1
        candidate.write_bytes(data)
        return candidate

    @staticmethod
    def _iter_outbox_files(
        workspace: Path, *, skip_empty: bool = False
    ) -> Iterator[tuple[Path, os.stat_result]]:
        outbox = workspace / "outbox"
        if not outbox.exists():
            return
        for dirpath, dirnames, filenames in os.walk(outbox):
            dirnames[:] = [d for d in dirnames if not d.startswith(".")]
            for name in filenames:
                if name.startswith("."):
                    continue
                p = Path(dirpath) / name
                try:
                    st = p.stat()
                except OSError:
                    continue
                if not p.is_file() or (skip_empty and st.st_size <= 0):
                    continue
                yield p, st

    @classmethod
    def snapshot_outbox(cls, workspace: Path) -> dict[Path, tuple[int, int]]:
        return {
            p.resolve(): (st.st_mtime_ns, st.st_size)
            for p, st in cls._iter_outbox_files(workspace, skip_empty=True)
        }

    @classmethod
    def diff_outbox(
        cls,
        workspace: Path,
        before: dict[Path, tuple[int, int]],
        exclude_sent: set[tuple[Path, int]] | None = None,
    ) -> list[Path]:
        after = cls.snapshot_outbox(workspace)
        excluded = exclude_sent or set()
        changed: list[tuple[int, Path]] = []
        for path, meta in after.items():
            if before.get(path) == meta:
                continue
            if (path, meta[0]) in excluded:
                continue
            changed.append((meta[0], path))
        changed.sort(key=lambda item: (item[0], str(item[1])))
        return [item[1] for item in changed]

    @classmethod
    def list_recent_outbox(
        cls, workspace: Path, limit: int = 20
    ) -> list[tuple[str, int, float]]:
        outbox = workspace / "outbox"
        items = [
            (p.relative_to(outbox).as_posix(), st.st_size, st.st_mtime)
            for p, st in cls._iter_outbox_files(workspace)
        ]
        items.sort(key=lambda item: item[2], reverse=True)
        return items[:limit]
