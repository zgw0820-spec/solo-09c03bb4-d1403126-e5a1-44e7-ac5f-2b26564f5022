"""FastAPI collector: demo page, task queue, idempotent report ingestion,
pause/resume gate, rotation proxy and Prometheus metrics.
"""
from __future__ import annotations

import base64
import threading
import time
from contextlib import asynccontextmanager
from typing import Any, Literal

from fastapi import FastAPI
from fastapi.responses import FileResponse, JSONResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

from . import config, db, probe
from .httpio import HttpError, request_json

STARTED_AT = time.time()

# Make sure the thumbnail directory exists before StaticFiles is constructed.
config.THUMB_DIR.mkdir(parents=True, exist_ok=True)


@asynccontextmanager
async def lifespan(app: FastAPI):
    config.DATA_DIR.mkdir(parents=True, exist_ok=True)
    config.THUMB_DIR.mkdir(parents=True, exist_ok=True)
    db.init_db()
    db.log_event("collector_start", "收集端启动（状态持久化于 SQLite，重启后续算）")
    # A probe file written by the supervisor just before a collector restart
    # must not be mistaken for a fresh round: our token registry starts empty.
    _cleanup_orphan_probes()
    yield


app = FastAPI(
    title="缩略图轮换演练 · 收集端",
    version="1.0.0",
    lifespan=lifespan,
)

app.mount(
    "/thumbnails",
    StaticFiles(directory=str(config.THUMB_DIR)),
    name="thumbnails",
)


# ---------------------------------------------------------------- models

class DispatchIn(BaseModel):
    kind: Literal["normal", "delayed"] = "normal"
    count: int = Field(default=1, ge=1, le=20)
    work_seconds: float | None = Field(default=None, ge=0, le=600)


class PauseIn(BaseModel):
    paused: bool


class ClaimIn(BaseModel):
    generation: str
    worker_name: str | None = None
    pid: int | None = None


class CompleteIn(BaseModel):
    task_id: str
    generation: str
    thumb_file: str | None = None
    thumb_url: str | None = None


class FailIn(BaseModel):
    task_id: str
    generation: str
    error: str = ""


class RegisterIn(BaseModel):
    generation: str
    worker_name: str | None = None
    pid: int | None = None
    started_at: float | None = None


class HeartbeatIn(BaseModel):
    generation: str
    worker_name: str | None = None
    pid: int | None = None
    state: Literal["starting", "running", "draining"] = "running"
    in_flight: int = Field(default=0, ge=0)
    completed: int = Field(default=0, ge=0)


class FinalizeIn(BaseModel):
    generation: str
    declared_success: int = Field(default=0, ge=0)
    exit_code: int = 0


class RedeliverIn(BaseModel):
    event_id: str | None = None


class ProbeRunIn(BaseModel):
    token: str | None = None


# ---------------------------------------------------------------- probe state

# Probe bookkeeping is process-local on the collector on purpose: it never
# touches task rows, generations or success counters, and a collector restart
# simply abandons any in-flight round (its token can never be reused).
_probe_lock = threading.Lock()
_probe_latest: dict[str, Any] = {"token": None, "result": None, "finished_at": None}


# ---------------------------------------------------------------- helpers

def _supervisor_state() -> dict[str, Any] | None:
    try:
        status, body = request_json(
            "GET", f"{config.SUPERVISOR_URL}/state", timeout=0.8
        )
        if status == 200 and isinstance(body, dict):
            return body
    except Exception:
        return None
    return None


def _cleanup_orphan_probes() -> None:
    """Collector start: drop every leftover probe file from its own mount and
    ask the supervisor (which owns the writable thumbnail volume) to do the
    same. A collector restart mid-probe must not leave files behind."""
    try:
        probe.sweep_probes(0, include_all=True)
    except Exception:
        pass
    try:
        request_json("POST", f"{config.SUPERVISOR_URL}/probe/reset", payload={}, timeout=1.0)
    except Exception:
        pass


def _remaining(deadline: float, cap: float) -> float:
    return max(0.0, min(cap, deadline - time.time()))


def _is_refused(exc: BaseException) -> bool:
    """True when the supervisor is definitely not there (write cannot happen).

    A hang / reset / slow answer is reported as a timeout instead.
    """
    text = str(exc).lower()
    return "refused" in text or "no route" in text or "name or service" in text


def _supervisor_failure(exc: BaseException, what: str) -> dict[str, Any]:
    if _is_refused(exc):
        return {
            "status": "write_failed",
            "error": f"监管器不可达（{what}）：无法写入探测文件",
        }
    return {"status": "timeout", "error": f"监管器响应超时（{what}）"}


def _probe_supervisor_write(token: str, deadline: float) -> dict[str, Any]:
    """Ask the supervisor to write the round's probe into its own mount.

    Returns ``status`` in {written, write_failed, timeout}.
    """
    budget = _remaining(deadline, 1.5)
    if budget <= 0:
        return {"status": "timeout", "error": "探测预算已耗尽（监管器响应过慢）"}
    try:
        status, caps = request_json(
            "GET", f"{config.SUPERVISOR_URL}/probe/capabilities", timeout=budget
        )
    except (HttpError, TimeoutError) as exc:
        return _supervisor_failure(exc, "能力检查")
    if status == 404:
        return {"status": "timeout", "error": "监管器版本不支持出图卷探测"}
    if status != 200 or not isinstance(caps, dict):
        return {"status": "write_failed", "error": f"监管器能力检查返回 HTTP {status}"}
    if not caps.get("writable_thumb_dir"):
        return {
            "status": "write_failed",
            "error": caps.get("error")
            or "监管器的缩略图挂载不可写（可能以只读方式挂载）",
            "mount": caps.get("thumb_dir"),
        }

    content = probe.build_supervisor_content(token, caps.get("current_id"))
    payload = {
        "token": token,
        "path": probe.probe_filename(token),
        "content_b64": base64.b64encode(content).decode("ascii"),
    }
    budget = _remaining(deadline, 2.5)
    if budget <= 0:
        return {"status": "timeout", "error": "探测预算已耗尽（写入请求未发出）"}
    try:
        status, body = request_json(
            "POST", f"{config.SUPERVISOR_URL}/probe/write",
            payload=payload, timeout=budget
        )
    except (HttpError, TimeoutError) as exc:
        return _supervisor_failure(exc, "写入")
    if status != 200 or not body.get("ok"):
        return {
            "status": "write_failed",
            "error": (body or {}).get("error") or f"监管器返回 HTTP {status}",
            "mount": (body or {}).get("mount") or caps.get("thumb_dir"),
        }
    if body.get("content_sha256") != probe.content_digest(content):
        return {
            "status": "write_failed",
            "error": "监管器写出的字节与请求内容不一致（挂载可能被替换）",
            "mount": body.get("mount") or caps.get("thumb_dir"),
        }
    result = {
        "status": "written",
        "mount": body.get("mount") or caps.get("thumb_dir"),
        "generation": body.get("generation"),
        "bytes": body.get("bytes"),
        "_expected_sha256": probe.content_digest(content),
    }
    return result


def _probe_read_round(token: str, expected_sha256: str, deadline: float) -> dict[str, Any]:
    """Poll OUR OWN mount for this round's file; compare exact bytes."""
    path = probe.probe_path(token)
    while True:
        if time.time() >= deadline:
            break
        try:
            if path.is_file():
                content = path.read_bytes()
                if len(content) > probe.MAX_CONTENT_BYTES:
                    return {"status": "unreadable", "reason": "文件过大"}
                if probe.content_digest(content) == expected_sha256:
                    return {"status": "match", "bytes": len(content)}
                return {
                    "status": "unreadable",
                    "reason": "内容与写入字节不一致",
                    "bytes": len(content),
                }
        except OSError as exc:
            return {"status": "unreadable", "reason": f"读取失败: {exc}"}
        time.sleep(0.15)
    return {
        "status": "unreadable",
        "reason": "探测文件已写入，但收集端的挂载在本轮预算内始终看不到它",
    }


def run_probe(token: str) -> dict[str, Any]:
    """Execute one full round and return a stable, token-tagged result.

    The round owns a unique token; callers must compare ``token`` before
    presenting it, so a late round can never answer a newer click.
    """
    started = time.time()
    deadline = started + config.PROBE_BUDGET
    result: dict[str, Any] = {
        "token": token,
        "started_at": started,
        "state": "timeout",
        "ok": False,
        "collector_mount": str(config.PROBE_DIR),
        "page_deadline_ms": config.PROBE_PAGE_TIMEOUT_MS,
    }
    try:
        write = _probe_supervisor_write(token, deadline)
        result["write"] = write
        result["supervisor_mount"] = write.get("mount")
        if write["status"] == "timeout":
            result["state"] = "timeout"
            result["error"] = write.get("error")
            return _finish(result, started)
        if write["status"] != "written":
            result["state"] = "write_failed"
            result["error"] = write.get("error")
            return _finish(result, started)

        read = _probe_read_round(token, write["_expected_sha256"], deadline)
        result["read"] = read
        if read["status"] == "match":
            result["state"] = "match"
            result["ok"] = True
            result["error"] = None
            result["bytes"] = read.get("bytes")
        else:
            result["state"] = "unreadable"
            reason = read.get("reason")
            result["error"] = "探测文件已写入，但收集端在自己的挂载读不到本轮原内容"
            if reason:
                result["read"]["reason"] = reason
        return _finish(result, started)
    except Exception as exc:  # noqa: BLE001 - a probe must never crash the page
        result["state"] = "timeout"
        result["error"] = f"探测异常: {type(exc).__name__}: {exc}"
        return _finish(result, started)


def _finish(result: dict[str, Any], started: float) -> dict[str, Any]:
    result["elapsed_ms"] = int((time.time() - started) * 1000)
    result["finished_at"] = time.time()
    if "_expected_sha256" in result.get("write", {}):
        result["write"].pop("_expected_sha256", None)
    with _probe_lock:
        _probe_latest["token"] = result["token"]
        _probe_latest["result"] = result
        _probe_latest["finished_at"] = result["finished_at"]
    return result


def _state_payload() -> dict[str, Any]:
    return db.snapshot(_supervisor_state())


# ---------------------------------------------------------------- page

@app.get("/", include_in_schema=False)
def index_page() -> FileResponse:
    return FileResponse(str(config.WEB_DIR / "index.html"))


@app.get("/api/health")
def health() -> dict[str, Any]:
    return {"ok": True, "paused": db.is_paused(), "uptime": time.time() - STARTED_AT}


@app.get("/api/state")
def get_state() -> dict[str, Any]:
    snap = _state_payload()
    sup = snap.get("supervisor") or {}
    snap["uptime"] = time.time() - STARTED_AT
    snap["server_time"] = time.time()
    snap["probe_mounts"] = {
        "collector": str(config.PROBE_DIR),
        "supervisor": sup.get("probe_dir"),
    }
    return snap


# ---------------------------------------------------------------- control

@app.post("/api/control/pause")
def control_pause(body: PauseIn) -> dict[str, Any]:
    result = db.set_paused(body.paused)
    return {"ok": True, **result, "state": _state_payload()}


@app.post("/api/tasks/dispatch")
def dispatch_tasks(body: DispatchIn) -> dict[str, Any]:
    if body.work_seconds is not None:
        work = body.work_seconds
    elif body.kind == "delayed":
        work = config.DELAYED_WORK_SECONDS
    else:
        work = config.NORMAL_WORK_SECONDS
    tasks = [db.create_task(body.kind, work) for _ in range(body.count)]
    return {"ok": True, "work_seconds": work, "tasks": tasks}


@app.post("/api/tasks/claim")
def claim_task(body: ClaimIn) -> dict[str, Any]:
    task = db.claim_task(body.generation)
    return {"ok": True, "task": task}


@app.get("/api/tasks/recent")
def recent_tasks(limit: int = 12) -> dict[str, Any]:
    return {"ok": True, "tasks": db.recent_tasks(min(max(limit, 1), 100))}


@app.post("/api/tasks/complete")
def complete_task(body: CompleteIn) -> dict[str, Any]:
    task = db.complete_task(
        body.task_id, body.generation, body.thumb_file, body.thumb_url
    )
    return {"ok": task is not None, "task": task}


@app.post("/api/tasks/fail")
def fail_task(body: FailIn) -> dict[str, Any]:
    task = db.fail_task(body.task_id, body.generation, body.error)
    return {"ok": task is not None, "task": task}


@app.post("/api/rotate")
def rotate_worker() -> JSONResponse:
    """Ask the supervisor to start a same-name new generation and drain the old."""
    try:
        status, body = request_json(
            "POST", f"{config.SUPERVISOR_URL}/rotate", payload={}, timeout=15
        )
    except HttpError as exc:
        return JSONResponse(
            {"ok": False, "error": f"无法联系工作进程监管器: {exc}"}, status_code=502
        )
    if status != 200 or not body.get("ok"):
        return JSONResponse(
            {"ok": False, "error": f"监管器返回 {status}: {body}"}, status_code=502
        )
    db.log_event(
        "rotate",
        f"轮换：{body.get('previous')} → {body.get('new_generation')}（同名 {config.WORKER_NAME}）",
        previous=body.get("previous"),
        new_generation=body.get("new_generation"),
        boot_id=body.get("boot_id"),
    )
    return JSONResponse({"ok": True, "supervisor": body, "state": _state_payload()})


# ---------------------------------------------------------------- volume probe

@app.post("/api/probe/volume")
def probe_volume(body: ProbeRunIn) -> dict[str, Any]:
    """One round of the thumbnail-volume check.

    A fresh token is minted per request; the supervisor writes that round's
    file into its mount, this collector reads it from its own mount and only
    reports success on an exact byte match. Results carry their ``token`` so
    the page can discard a late answer from an older round.
    """
    token = body.token or probe.new_token()
    result = run_probe(token)
    db.log_event(
        "volume_probe",
        {
            "match": "出图卷检查通过",
            "write_failed": "出图卷检查失败：写入失败",
            "unreadable": "出图卷检查失败：已写入但收集端读不到原内容",
            "timeout": "出图卷检查失败：探测超时",
        }.get(result["state"], result["state"])
        + f"（token={token[:8]}… {result['elapsed_ms']}ms）",
        token=token,
        state=result["state"],
        elapsed_ms=result["elapsed_ms"],
        supervisor_mount=result.get("supervisor_mount"),
        collector_mount=result.get("collector_mount"),
    )
    return {"ok": result["ok"], **result}


@app.get("/api/probe/latest")
def probe_latest() -> dict[str, Any]:
    with _probe_lock:
        return {
            "ok": True,
            "token": _probe_latest["token"],
            "result": _probe_latest["result"],
            "finished_at": _probe_latest["finished_at"],
        }


# ---------------------------------------------------------------- worker callbacks

@app.post("/api/generations/register")
def register_generation(body: RegisterIn) -> dict[str, Any]:
    db.register_generation(
        body.generation,
        body.worker_name or config.WORKER_NAME,
        body.pid,
        body.started_at,
    )
    return {"ok": True}


@app.post("/api/generations/heartbeat")
def generation_heartbeat(body: HeartbeatIn) -> dict[str, Any]:
    db.heartbeat_generation(
        body.generation, body.state, body.in_flight, body.completed, body.pid
    )
    return {"ok": True}


@app.post("/api/generations/finalize")
def finalize_generation(body: FinalizeIn) -> dict[str, Any]:
    db.finalize_generation(body.generation, body.declared_success, body.exit_code)
    return {"ok": True}


# ---------------------------------------------------------------- reports

@app.post("/api/reports")
def receive_report(payload: dict[str, Any]) -> dict[str, Any]:
    """Worker success report. Idempotent on ``event_id``; safe to retry."""
    required = ("event_id", "generation", "task_id")
    missing = [k for k in required if not payload.get(k)]
    if missing:
        return JSONResponse(
            {"ok": False, "error": f"missing fields: {missing}"}, status_code=422
        )
    result = db.ingest_report(payload)
    result["ok"] = True
    return result


@app.post("/api/debug/redeliver-last")
def redeliver_last(body: RedeliverIn) -> dict[str, Any]:
    """Re-POST the most recent stored event over HTTP to prove idempotency."""
    payload = db.latest_event_payload(body.event_id)
    if payload is None:
        return JSONResponse({"ok": False, "error": "没有可重发的上报"}, status_code=404)
    try:
        status, resp = request_json(
            "POST", f"{config.SELF_URL}/api/reports", payload=payload, timeout=10
        )
    except HttpError as exc:
        return JSONResponse({"ok": False, "error": str(exc)}, status_code=502)
    db.log_event(
        "redeliver",
        f"幂等重发 {payload['event_id']} → HTTP {status} / {resp.get('result')}",
        event_id=payload["event_id"],
        http_status=status,
        result=resp.get("result"),
    )
    return {"ok": status == 200, "payload": payload, "http_status": status, "response": resp}


# ---------------------------------------------------------------- metrics

def _prometheus_text(snap: dict[str, Any]) -> str:
    wname = config.WORKER_NAME
    lines: list[str] = []

    def header(kind: str, name: str, help_text: str) -> None:
        lines.append(f"# HELP {name} {help_text}")
        lines.append(f"# TYPE {name} {kind}")

    header("counter", "thumbnail_success_total",
           "已入账的缩略图成功件数（跨所有工作进程代次，收集端重启后续算）")
    lines.append(f'thumbnail_success_total{{worker="{wname}"}} {snap["total_success"]}')

    header("gauge", "thumbnail_reports_staged",
           "暂停收数期间已接收但尚未入账的上报条数")
    lines.append(f'thumbnail_reports_staged {snap["staged_total"]}')

    header("gauge", "thumbnail_collection_paused",
           "收数暂停开关：1=暂停（上报暂存），0=收数中")
    lines.append(f'thumbnail_collection_paused {1 if snap["paused"] else 0}')

    header("counter", "thumbnail_report_duplicate_hits_total",
           "观测到的重复上报投递次数（重复不重复计数）")
    lines.append(f'thumbnail_report_duplicate_hits_total {snap["duplicate_hits"]}')

    header("gauge", "thumbnail_tasks", "样例任务按状态计数")
    for status in ("pending", "claimed", "done", "failed"):
        lines.append(
            f'thumbnail_tasks{{status="{status}"}} {snap["tasks"].get(status, 0)}'
        )

    header("counter", "thumbnail_worker_generation_success_total",
           "每个工作进程代次已入账的成功件数（每代从零累计）")
    header("gauge", "thumbnail_worker_generation_staged",
           "每个代次暂存待补齐的上报条数")
    header("gauge", "thumbnail_worker_generation_declared_final",
           "旧进程退出时自报的本代最终成功量")
    header("gauge", "thumbnail_generation_process_alive",
           "监管器观测到的代次进程存活状态（1=存活，0=已退出/未知）")

    for g in snap["generations"]:
        gid = g["id"]
        state = g.get("state") or "unknown"
        labels = f'worker="{wname}",generation="{gid}",state="{state}"'
        lines.append(
            f"thumbnail_worker_generation_success_total{{{labels}}} {g['booked']}"
        )
        lines.append(
            f'thumbnail_worker_generation_staged{{worker="{wname}",generation="{gid}"}} '
            f"{g['staged_count']}"
        )
        declared = g.get("declared_success")
        lines.append(
            f'thumbnail_worker_generation_declared_final{{worker="{wname}",generation="{gid}"}} '
            f"{declared if declared is not None else 0}"
        )
        alive = g.get("process_alive")
        lines.append(
            f'thumbnail_generation_process_alive{{generation="{gid}"}} '
            f"{1 if alive else 0}"
        )

    header("gauge", "thumbnail_collector_uptime_seconds", "收集端进程已运行秒数")
    lines.append(f"thumbnail_collector_uptime_seconds {time.time() - STARTED_AT:.3f}")

    return "\n".join(lines) + "\n"


@app.get("/metrics")
def metrics() -> PlainTextResponse:
    snap = db.snapshot(None)  # metrics must not depend on supervisor reachability
    return PlainTextResponse(
        _prometheus_text(snap),
        media_type="text/plain; version=0.0.4; charset=utf-8",
    )


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("app.collector:app", host=config.HOST, port=config.PORT, log_level="info")
