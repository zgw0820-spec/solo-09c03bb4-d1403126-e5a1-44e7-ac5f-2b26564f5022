"""SQLite persistence and idempotent ingestion for the rotation drill.

Key invariants
--------------
* Every successful thumbnail produces exactly one deterministic event id
  ``<generation>:<task_id>:success``. Re-delivery of the same event is a
  no-op for counters (``dup_hits`` is only observability).
* While collection is paused, incoming events are durably *staged*
  (``applied=0``); ``/metrics`` and the totals only count ``applied=1`` rows.
  Resuming applies the staged set in one transaction, so the old generation's
  final successes are booked exactly once.
* All counters are derived from the event table, so restarting the collector
  continues from already-booked amounts with no in-memory state.
"""
from __future__ import annotations

import json
import sqlite3
import time
import uuid
from contextlib import contextmanager
from typing import Any, Iterator

from . import config

SCHEMA = """
CREATE TABLE IF NOT EXISTS kv (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS control_log (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    ts      REAL NOT NULL,
    kind    TEXT NOT NULL,
    message TEXT NOT NULL,
    data    TEXT NOT NULL DEFAULT '{}'
);

CREATE TABLE IF NOT EXISTS tasks (
    id            TEXT PRIMARY KEY,
    kind          TEXT NOT NULL,              -- normal | delayed
    work_seconds  REAL NOT NULL,
    status        TEXT NOT NULL DEFAULT 'pending', -- pending|claimed|done|failed
    created_at    REAL NOT NULL,
    claimed_by    TEXT,
    claimed_at    REAL,
    finished_at   REAL,
    thumb_file    TEXT,
    thumb_url     TEXT,
    error         TEXT
);
CREATE INDEX IF NOT EXISTS idx_tasks_status ON tasks(status, created_at);

CREATE TABLE IF NOT EXISTS generations (
    id                 TEXT PRIMARY KEY,      -- e.g. g1, g2 (unique per supervisor sequence)
    worker_name        TEXT NOT NULL,        -- same logical name for every generation
    pid                INTEGER,
    started_at         REAL NOT NULL,
    last_heartbeat_at  REAL,
    state              TEXT NOT NULL DEFAULT 'starting', -- starting|running|draining|exited
    in_flight          INTEGER NOT NULL DEFAULT 0,
    completed          INTEGER NOT NULL DEFAULT 0,      -- rendered by this process (from heartbeats)
    declared_success   INTEGER,             -- final cumulative count sent at graceful exit
    final_at           REAL,
    exit_code          INTEGER,
    note               TEXT
);

CREATE TABLE IF NOT EXISTS report_events (
    event_id     TEXT PRIMARY KEY,           -- deterministic idempotency key
    generation   TEXT NOT NULL,
    worker_name  TEXT NOT NULL,
    task_id      TEXT NOT NULL,
    seq          INTEGER NOT NULL DEFAULT 0, -- per-generation monotonic sequence
    kind         TEXT,
    thumb_url    TEXT,
    created_at   REAL NOT NULL,              -- worker clock
    received_at  REAL NOT NULL,
    applied      INTEGER NOT NULL DEFAULT 1, -- 1 = booked, 0 = staged while paused
    dup_hits     INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_events_gen_applied ON report_events(generation, applied);
CREATE INDEX IF NOT EXISTS idx_events_received ON report_events(received_at);
"""


def connect() -> sqlite3.Connection:
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(str(config.DB_PATH), timeout=30)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=NORMAL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@contextmanager
def db() -> Iterator[sqlite3.Connection]:
    conn = connect()
    try:
        yield conn
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()


def init_db() -> None:
    with db() as conn:
        conn.executescript(SCHEMA)
        conn.execute(
            "INSERT OR IGNORE INTO kv(key, value) VALUES('paused', '0')"
        )


# ---------------------------------------------------------------- kv / log

def kv_get(key: str, default: str | None = None) -> str | None:
    with db() as conn:
        row = conn.execute("SELECT value FROM kv WHERE key=?", (key,)).fetchone()
        return row["value"] if row else default


def is_paused() -> bool:
    return kv_get("paused", "0") == "1"


def log_event(event_kind: str, message: str, **data: Any) -> None:
    with db() as conn:
        conn.execute(
            "INSERT INTO control_log(ts, kind, message, data) VALUES(?,?,?,?)",
            (time.time(), event_kind, message, json.dumps(data, ensure_ascii=False, default=str)),
        )


def set_paused(paused: bool) -> dict[str, Any]:
    """Pause/resume ingestion. Resuming atomically books all staged events."""
    now = time.time()
    with db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        if paused:
            conn.execute(
                "INSERT INTO kv(key,value) VALUES('paused','1') "
                "ON CONFLICT(key) DO UPDATE SET value='1'"
            )
            conn.execute(
                "INSERT INTO control_log(ts,kind,message,data) VALUES(?,?,?,?)",
                (now, "pause", "收数已暂停：新上报先暂存，不计入 /metrics 总数", "{}"),
            )
            return {"paused": True, "applied_on_resume": 0}

        conn.execute(
            "INSERT INTO kv(key,value) VALUES('paused','0') "
            "ON CONFLICT(key) DO UPDATE SET value='0'"
        )
        cur = conn.execute("UPDATE report_events SET applied=1 WHERE applied=0")
        applied = cur.rowcount
        conn.execute(
            "INSERT INTO control_log(ts,kind,message,data) VALUES(?,?,?,?)",
            (now, "resume", f"收数恢复：补齐暂存上报 {applied} 条", json.dumps({"applied": applied})),
        )
        return {"paused": False, "applied_on_resume": applied}


# ---------------------------------------------------------------- tasks

def _task_to_dict(row: sqlite3.Row) -> dict[str, Any]:
    return dict(row)


def create_task(kind: str, work_seconds: float) -> dict[str, Any]:
    task_id = "t-" + uuid.uuid4().hex[:12]
    now = time.time()
    with db() as conn:
        conn.execute(
            "INSERT INTO tasks(id, kind, work_seconds, status, created_at) "
            "VALUES(?,?,?,'pending',?)",
            (task_id, kind, float(work_seconds), now),
        )
    label = "延时" if kind == "delayed" else "普通"
    log_event(
        "task_dispatch",
        f"派发{label}任务 {task_id}（约 {work_seconds:.1f}s）",
        task_id=task_id,
        kind=kind,
        work_seconds=work_seconds,
    )
    return get_task(task_id)  # type: ignore[return-value]


def get_task(task_id: str) -> dict[str, Any] | None:
    with db() as conn:
        row = conn.execute("SELECT * FROM tasks WHERE id=?", (task_id,)).fetchone()
        return _task_to_dict(row) if row else None


def recent_tasks(limit: int = 12) -> list[dict[str, Any]]:
    with db() as conn:
        rows = conn.execute(
            "SELECT * FROM tasks ORDER BY created_at DESC, rowid DESC LIMIT ?",
            (int(limit),),
        ).fetchall()
        return [dict(r) for r in rows]


def claim_task(generation: str) -> dict[str, Any] | None:
    """Atomically claim the oldest pending task for a worker generation."""
    with db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute(
            "SELECT id FROM tasks WHERE status='pending' "
            "ORDER BY created_at ASC, rowid ASC LIMIT 1"
        ).fetchone()
        if row is None:
            return None
        task_id = row["id"]
        conn.execute(
            "UPDATE tasks SET status='claimed', claimed_by=?, claimed_at=? "
            "WHERE id=? AND status='pending'",
            (generation, time.time(), task_id),
        )
    return get_task(task_id)


def complete_task(task_id: str, generation: str, thumb_file: str | None,
                  thumb_url: str | None) -> dict[str, Any] | None:
    with db() as conn:
        conn.execute(
            "UPDATE tasks SET status='done', finished_at=?, thumb_file=?, thumb_url=? "
            "WHERE id=? AND claimed_by=?",
            (time.time(), thumb_file, thumb_url, task_id, generation),
        )
    return get_task(task_id)


def fail_task(task_id: str, generation: str, error: str) -> dict[str, Any] | None:
    with db() as conn:
        conn.execute(
            "UPDATE tasks SET status='failed', finished_at=?, error=? "
            "WHERE id=? AND claimed_by=?",
            (time.time(), error[:1000], task_id, generation),
        )
    return get_task(task_id)


# ---------------------------------------------------------------- generations

def register_generation(gid: str, worker_name: str, pid: int | None,
                        started_at: float | None = None) -> None:
    now = time.time()
    with db() as conn:
        conn.execute(
            """
            INSERT INTO generations
                (id, worker_name, pid, started_at, last_heartbeat_at, state,
                 in_flight, completed, declared_success, final_at, exit_code, note)
            VALUES (?, ?, ?, ?, ?, 'starting', 0, 0, NULL, NULL, NULL, NULL)
            ON CONFLICT(id) DO UPDATE SET
                worker_name=excluded.worker_name,
                pid=excluded.pid,
                started_at=excluded.started_at,
                last_heartbeat_at=excluded.last_heartbeat_at,
                state='starting',
                in_flight=0,
                completed=0,
                declared_success=NULL,
                final_at=NULL,
                exit_code=NULL,
                note=NULL
            """,
            (gid, worker_name, pid, started_at or now, now),
        )
    log_event("gen_register", f"工作进程代次 {gid} 注册（同名 {worker_name}，pid={pid}）",
              generation=gid, pid=pid)


def heartbeat_generation(gid: str, state: str, in_flight: int, completed: int,
                       pid: int | None = None) -> None:
    with db() as conn:
        conn.execute(
            """
            UPDATE generations SET
                last_heartbeat_at=?,
                state=CASE WHEN state='exited' THEN 'exited' ELSE ? END,
                in_flight=?,
                completed=?,
                pid=COALESCE(?, pid)
            WHERE id=?
            """,
            (time.time(), state, int(in_flight), int(completed), pid, gid),
        )


def finalize_generation(gid: str, declared_success: int, exit_code: int = 0) -> None:
    with db() as conn:
        conn.execute(
            "UPDATE generations SET state='exited', declared_success=?, final_at=?, "
            "exit_code=?, last_heartbeat_at=? WHERE id=?",
            (int(declared_success), time.time(), int(exit_code), time.time(), gid),
        )
    log_event(
        "gen_exit",
        f"代次 {gid} 已退出：自报累计成功 {declared_success} 件（exit={exit_code}）",
        generation=gid, declared_success=declared_success, exit_code=exit_code,
    )


# ---------------------------------------------------------------- reports

def ingest_report(p: dict[str, Any]) -> dict[str, Any]:
    """Idempotent report ingestion. See module docstring for invariants."""
    event_id = str(p["event_id"])
    paused = is_paused()
    now = time.time()
    with db() as conn:
        conn.execute("BEGIN IMMEDIATE")
        existing = conn.execute(
            "SELECT applied, dup_hits FROM report_events WHERE event_id=?",
            (event_id,),
        ).fetchone()
        if existing is not None:
            conn.execute(
                "UPDATE report_events SET dup_hits=dup_hits+1 WHERE event_id=?",
                (event_id,),
            )
            new_dup_hits = existing["dup_hits"] + 1
            return {
                "result": "duplicate",
                "event_id": event_id,
                "applied": bool(existing["applied"]),
                "counted": bool(existing["applied"]),
                "staged": not bool(existing["applied"]),
                "dup_hits": new_dup_hits,
                "paused": paused,
            }

        applied = 0 if paused else 1
        conn.execute(
            """
            INSERT INTO report_events
                (event_id, generation, worker_name, task_id, seq, kind, thumb_url,
                 created_at, received_at, applied, dup_hits)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0)
            """,
            (
                event_id,
                str(p["generation"]),
                str(p.get("worker_name") or config.WORKER_NAME),
                str(p["task_id"]),
                int(p.get("seq", 0) or 0),
                p.get("kind"),
                p.get("thumb_url"),
                float(p.get("ts") or now),
                now,
                applied,
            ),
        )
        return {
            "result": "accepted",
            "event_id": event_id,
            "applied": applied == 1,
            "counted": applied == 1,
            "staged": applied == 0,
            "dup_hits": 0,
            "paused": paused,
        }


def latest_event_payload(event_id: str | None = None) -> dict[str, Any] | None:
    with db() as conn:
        if event_id:
            row = conn.execute(
                "SELECT * FROM report_events WHERE event_id=?", (event_id,)
            ).fetchone()
        else:
            row = conn.execute(
                "SELECT * FROM report_events ORDER BY received_at DESC, rowid DESC LIMIT 1"
            ).fetchone()
    if row is None:
        return None
    r = dict(row)
    return {
        "event_id": r["event_id"],
        "generation": r["generation"],
        "worker_name": r["worker_name"],
        "task_id": r["task_id"],
        "seq": r["seq"],
        "kind": r["kind"],
        "thumb_url": r["thumb_url"],
        "ts": r["created_at"],
    }


# ---------------------------------------------------------------- snapshot

def snapshot(supervisor_state: dict[str, Any] | None = None) -> dict[str, Any]:
    with db() as conn:
        paused_row = conn.execute("SELECT value FROM kv WHERE key='paused'").fetchone()
        paused = (paused_row["value"] if paused_row else "0") == "1"

        total_success = conn.execute(
            "SELECT COUNT(*) c FROM report_events WHERE applied=1"
        ).fetchone()["c"]
        staged_total = conn.execute(
            "SELECT COUNT(*) c FROM report_events WHERE applied=0"
        ).fetchone()["c"]
        duplicate_hits = conn.execute(
            "SELECT COALESCE(SUM(dup_hits),0) c FROM report_events"
        ).fetchone()["c"]

        task_counts: dict[str, int] = {}
        for row in conn.execute("SELECT status, COUNT(*) c FROM tasks GROUP BY status"):
            task_counts[row["status"]] = row["c"]

        gen_rows = [dict(r) for r in conn.execute(
            "SELECT * FROM generations ORDER BY started_at ASC, rowid ASC"
        )]
        count_rows = conn.execute(
            """
            SELECT generation,
                   SUM(CASE WHEN applied=1 THEN 1 ELSE 0 END) AS booked,
                   SUM(CASE WHEN applied=0 THEN 1 ELSE 0 END) AS staged
            FROM report_events GROUP BY generation
            """
        ).fetchall()
        counts = {r["generation"]: {"booked": r["booked"], "staged": r["staged"]}
                  for r in count_rows}

        recent_events = [dict(r) for r in conn.execute(
            """
            SELECT event_id, generation, task_id, seq, kind, applied, dup_hits,
                   received_at
            FROM report_events ORDER BY received_at DESC, rowid DESC LIMIT 20
            """
        )]
        log_rows = [dict(r) for r in conn.execute(
            "SELECT id, ts, kind, message, data FROM control_log "
            "ORDER BY id DESC LIMIT 30"
        )]

    sup_gens = {g["id"]: g for g in (supervisor_state or {}).get("generations", [])}
    for g in gen_rows:
        c = counts.get(g["id"], {"booked": 0, "staged": 0})
        g["booked"] = c["booked"]
        g["staged_count"] = c["staged"]
        sg = sup_gens.get(g["id"])
        if sg is not None:
            g["process_alive"] = sg.get("alive")
            g["supervisor_exit_code"] = sg.get("exit_code")
            if not g.get("pid") and sg.get("pid"):
                g["pid"] = sg["pid"]
        else:
            g["process_alive"] = None
            g["supervisor_exit_code"] = None

        declared = g.get("declared_success")
        if g["state"] == "exited" and declared is not None:
            # Caught-up means every success the old process claimed to render
            # is now booked (no staged residue, no missing event).
            g["caught_up"] = (g["booked"] == declared and g["staged_count"] == 0)
        else:
            g["caught_up"] = None

    return {
        "paused": paused,
        "total_success": int(total_success),
        "staged_total": int(staged_total),
        "duplicate_hits": int(duplicate_hits),
        "tasks": {
            "pending": task_counts.get("pending", 0),
            "claimed": task_counts.get("claimed", 0),
            "done": task_counts.get("done", 0),
            "failed": task_counts.get("failed", 0),
        },
        "generations": gen_rows,
        "recent_events": recent_events,
        "log": log_rows,
        "supervisor": supervisor_state,
    }
