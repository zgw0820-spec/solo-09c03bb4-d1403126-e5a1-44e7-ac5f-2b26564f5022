"""Shared helpers for the "check thumbnail volume" probe (检查出图卷).

One probe round is a unique ``token``. The supervisor writes the round's
file into ITS OWN ``thumbnails`` mount; the collector reads it from ITS OWN
mount and compares the exact bytes. Round tokens never overlap, so a late
result from an older round can never answer a newer one.

The probe deliberately does **not** touch the task queue, generations or any
success counters: it only reads/writes one tiny file under ``PROBE_DIR``.
"""
from __future__ import annotations

import hashlib
import re
import time
from pathlib import Path

from . import config

TOKEN_RE = re.compile(r"^[0-9a-f]{16,64}$")
MAX_CONTENT_BYTES = 16 * 1024


def new_token() -> str:
    import uuid

    return uuid.uuid4().hex


def probe_filename(token: str) -> str:
    if not TOKEN_RE.match(token):
        raise ValueError("invalid probe token")
    return f"probe-{token}.bin"


def probe_path(token: str) -> Path:
    return config.PROBE_DIR / probe_filename(token)


def build_supervisor_content(token: str, generation: str | None) -> bytes:
    """Expected bytes for a round; the supervisor writes exactly these."""
    payload = (
        "thumb-volume-probe\n"
        f"token={token}\n"
        f"side=supervisor\n"
        f"generation={generation or '-'}\n"
        f"written_at={time.time():.6f}\n"
    )
    return payload.encode("utf-8")


def content_digest(content: bytes) -> str:
    return hashlib.sha256(content).hexdigest()


def atomic_write(path: Path, content: bytes) -> None:
    """Write via tmp+rename so a concurrent reader never sees a partial file."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_bytes(content)
    tmp.replace(path)


def remove_probe(path: Path) -> None:
    try:
        path.unlink()
    except FileNotFoundError:
        pass


def sweep_probes(older_than_seconds: float, *, include_all: bool = False) -> int:
    """Delete stale probe/tmp files. Returns the number removed.

    Called by the supervisor: it owns the writable thumbnail mount and can
    clean leftovers even when the collector restarted in the middle of a
    probe (the collector cannot answer, so the file is garbage).
    """
    removed = 0
    directory = config.PROBE_DIR
    if not directory.is_dir():
        return 0
    deadline = time.time() - older_than_seconds
    try:
        entries = list(directory.iterdir())
    except OSError:
        return 0
    for path in entries:
        if not path.is_file():
            continue
        if not (path.name.startswith("probe-") and
                (path.name.endswith(".bin") or path.name.endswith(".tmp"))):
            continue
        try:
            age = path.stat().st_mtime
        except OSError:
            continue
        if include_all or age < deadline:
            try:
                path.unlink()
                removed += 1
            except OSError:
                pass
    return removed
