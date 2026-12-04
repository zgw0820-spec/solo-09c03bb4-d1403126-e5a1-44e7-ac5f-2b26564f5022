"""Central configuration for the thumbnail rotation drill.

All paths/endpoints can be overridden by environment variables so the same
image runs both under Docker Compose and as plain local processes.
"""
from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def _path(env_name: str, default: Path) -> Path:
    raw = os.environ.get(env_name)
    return Path(raw).expanduser() if raw else default


DATA_DIR = _path("DATA_DIR", PROJECT_ROOT / "data")
THUMB_DIR = _path("THUMB_DIR", DATA_DIR / "thumbnails")
WORKER_STATE_DIR = _path("WORKER_STATE_DIR", DATA_DIR / "worker-state")
DB_PATH = Path(os.environ.get("DB_PATH", str(DATA_DIR / "collector.db")))
WEB_DIR = Path(os.environ.get("WEB_DIR", str(PROJECT_ROOT / "web")))

# Volume self-check ("检查出图卷"): the supervisor writes a per-round probe
# file into ITS thumbnail mount; the collector reads it from ITS OWN mount and
# compares bytes. All probe files live in this subdirectory of THUMB_DIR.
PROBE_DIR = _path("PROBE_DIR", THUMB_DIR / ".volume-probe")
# Supervisor deletes leftover probe files after this many seconds; the cleaner
# also sweeps everything at supervisor boot.
PROBE_TTL = float(os.environ.get("PROBE_TTL", "10.0"))
PROBE_CLEAN_INTERVAL = float(os.environ.get("PROBE_CLEAN_INTERVAL", "1.0"))
# Collector's total polling budget (must stay below the page's 5 s deadline).
PROBE_BUDGET = float(os.environ.get("PROBE_BUDGET", "4.5"))
# Page-side abort deadline (kept in the HTML, duplicated here for docs/tests).
PROBE_PAGE_TIMEOUT_MS = int(os.environ.get("PROBE_PAGE_TIMEOUT_MS", "5000"))

# Collector (FastAPI demo page + metrics + ingestion + task queue).
COLLECTOR_URL = os.environ.get("COLLECTOR_URL", "http://127.0.0.1:8000").rstrip("/")
# Supervisor that owns worker generation subprocesses.
SUPERVISOR_URL = os.environ.get("SUPERVISOR_URL", "http://127.0.0.1:8081").rstrip("/")
# Used by the page's "redeliver last report" debug button (self HTTP call).
SELF_URL = os.environ.get("SELF_URL", "http://127.0.0.1:8000").rstrip("/")

HOST = os.environ.get("HOST", "0.0.0.0")
PORT = int(os.environ.get("PORT", "8000"))
SUPERVISOR_HOST = os.environ.get("SUPERVISOR_HOST", "0.0.0.0")
SUPERVISOR_PORT = int(os.environ.get("SUPERVISOR_PORT", "8081"))

# The worker keeps the SAME logical name across generations ("same-name stand-in").
WORKER_NAME = os.environ.get("WORKER_NAME", "thumb-worker")

# Simulated processing time per task (the thumbnail rendering itself is real).
NORMAL_WORK_SECONDS = float(os.environ.get("NORMAL_WORK_SECONDS", "0.6"))
DELAYED_WORK_SECONDS = float(os.environ.get("DELAYED_WORK_SECONDS", "12.0"))
WORKER_THREADS = int(os.environ.get("WORKER_THREADS", "2"))
POLL_INTERVAL = float(os.environ.get("POLL_INTERVAL", "0.6"))
HEARTBEAT_INTERVAL = float(os.environ.get("HEARTBEAT_INTERVAL", "2.0"))
DRAIN_TIMEOUT = float(os.environ.get("DRAIN_TIMEOUT", "30.0"))
HTTP_TIMEOUT = float(os.environ.get("HTTP_TIMEOUT", "10.0"))
