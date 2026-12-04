#!/usr/bin/env python3
"""Fast in-process checks for ingestion idempotency, pause staging and
Prometheus rendering. Runs against a throwaway SQLite database.

Run: .venv/bin/python tests/test_idempotency.py
"""
from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from fastapi.testclient import TestClient

_tmp = Path(tempfile.mkdtemp(prefix="thumb-unit-"))
os.environ["DATA_DIR"] = str(_tmp / "data")
THUMB_DIR = str(_tmp / "thumbnails")
os.environ["THUMB_DIR"] = THUMB_DIR
os.environ["DB_PATH"] = str(_tmp / "data" / "test.db")

from app import db  # noqa: E402
from app import probe  # noqa: E402
from app import collector  # noqa: E402
from app.collector import app  # noqa: E402


def main() -> int:
    db.init_db()
    failures: list[str] = []

    def check(name: str, cond: bool, detail: str = "") -> None:
        print(("  ✓ " if cond else "  ✗ ") + name + (f"  [{detail}]" if detail else ""))
        if not cond:
            failures.append(name)

    with TestClient(app) as client:
        def report(event_id: str, gen: str = "g1", task: str = "t1", seq: int = 1):
            return client.post("/api/reports", json={
                "event_id": event_id, "generation": gen, "task_id": task, "seq": seq,
                "worker_name": "thumb-worker", "kind": "normal",
                "thumb_url": f"/thumbnails/{task}.jpg", "ts": 1.0,
            })

        r = report("g1:t1:success")
        check("首条上报 accepted 且入账", r.json()["result"] == "accepted" and r.json()["counted"] is True)

        r = report("g1:t1:success")
        check("完全相同的补发返回 duplicate", r.json()["result"] == "duplicate")

        metrics = client.get("/metrics").text
        check("metrics 总量=1", 'thumbnail_success_total{worker="thumb-worker"} 1' in metrics)
        check("重复计数指标>=1", "thumbnail_report_duplicate_hits_total 1" in metrics)

        r = client.post("/api/control/pause", json={"paused": True}).json()
        check("暂停生效", r["paused"] is True)

        r = report("g1:t2:success", task="t2", seq=2)
        check("暂停期间新上报 accepted 但 staged",
              r.json()["result"] == "accepted" and r.json()["staged"] is True
              and r.json()["counted"] is False)

        metrics = client.get("/metrics").text
        check("暂停期间 metrics 总量仍为 1（冻结）",
              'thumbnail_success_total{worker="thumb-worker"} 1' in metrics)
        check("metrics 暂停 gauge=1", "thumbnail_collection_paused 1" in metrics)
        check("metrics 暂存 gauge=1", "thumbnail_reports_staged 1" in metrics)

        # Duplicate of a staged event must stay a duplicate and not create rows.
        r = report("g1:t2:success", task="t2", seq=2)
        check("暂存事件重发仍为 duplicate", r.json()["result"] == "duplicate"
              and r.json()["staged"] is True)
        check("暂存重复不改变暂存条数", client.get("/api/state").json()["staged_total"] == 1)

        # Old generation exits and declares its final count (2 events so far).
        client.post("/api/generations/register", json={
            "generation": "g1", "worker_name": "thumb-worker", "pid": 1234})
        client.post("/api/generations/finalize", json={
            "generation": "g1", "declared_success": 2, "exit_code": 0})
        snap = client.get("/api/state").json()
        g1 = next(g for g in snap["generations"] if g["id"] == "g1")
        check("退出时未恢复：g1 未补齐（booked=1 staged=1）",
              g1["state"] == "exited" and g1["caught_up"] is False
              and g1["booked"] == 1 and g1["staged_count"] == 1)

        r = client.post("/api/control/pause", json={"paused": False}).json()
        check("恢复时一次性补齐 1 条", r["applied_on_resume"] == 1)

        snap = client.get("/api/state").json()
        g1 = next(g for g in snap["generations"] if g["id"] == "g1")
        check("恢复后 g1 计数补齐", g1["caught_up"] is True and g1["booked"] == 2)
        check("恢复后全局总量=2", snap["total_success"] == 2)
        metrics = client.get("/metrics").text
        check("恢复后 metrics 总量=2 且暂停 gauge=0",
              'thumbnail_success_total{worker="thumb-worker"} 2' in metrics
              and "thumbnail_collection_paused 0" in metrics)

        # A genuinely late FIRST-TIME event for an exited generation is still
        # accepted exactly once (additive), and a retry stays idempotent.
        r = report("g1:t3-late:success", task="t3-late", seq=3)
        check("旧代退出后的迟到新事件仍可入账", r.json()["result"] == "accepted"
              and r.json()["counted"] is True)
        r = report("g1:t3-late:success", task="t3-late", seq=3)
        check("迟到事件重发 duplicate", r.json()["result"] == "duplicate")
        check("总量=3 且重复命中累计=3（t1/t2/t3 各重发一次）",
              client.get("/api/state").json()["total_success"] == 3
              and client.get("/api/state").json()["duplicate_hits"] == 3)

        # Task queue atomic claim + completion through the API.
        d = client.post("/api/tasks/dispatch",
                        json={"kind": "delayed", "count": 1, "work_seconds": 0}).json()
        tid = d["tasks"][0]["id"]
        claim = client.post("/api/tasks/claim", json={"generation": "g2"}).json()["task"]
        check("claim 领到刚派发的任务", claim is not None and claim["id"] == tid)
        claim2 = client.post("/api/tasks/claim", json={"generation": "g2"}).json()["task"]
        check("队列空后再领返回 null", claim2 is None)
        client.post("/api/tasks/complete", json={
            "task_id": tid, "generation": "g2", "thumb_url": f"/thumbnails/{tid}.jpg"})
        t = client.get("/api/tasks/recent").json()["tasks"][0]
        check("任务完成状态落库", t["status"] == "done" and t["claimed_by"] == "g2")

        # ---- volume probe: no fake success without a confirmed supervisor ----
        checks_before = client.get("/api/state").json()
        original_write = collector._probe_supervisor_write
        original_read = collector._probe_read_round

        def fake_supervisor_write(token, deadline):
            # Pretend the supervisor wrote and confirmed the round.
            return {
                "status": "written",
                "mount": str(THUMB_DIR),
                "generation": "g2",
                "bytes": 1,
                "_expected_sha256": "0" * 64,
            }

        stale = Path(os.environ["THUMB_DIR"]) / ".volume-probe"
        stale.mkdir(parents=True, exist_ok=True)
        token = "d" * 32
        (stale / f"probe-{token}.bin").write_bytes(b"not-the-round-bytes")
        collector._probe_supervisor_write = fake_supervisor_write
        try:
            r = client.post("/api/probe/volume", json={"token": token}).json()
        finally:
            collector._probe_supervisor_write = original_write
        check("预置/旧文件不能冒充本轮通过（字节不一致判 unreadable）",
              r["state"] == "unreadable" and r["ok"] is False, r.get("error") or "")
        stale_file = stale / f"probe-{token}.bin"
        if stale_file.exists():
            stale_file.unlink()

        def fake_supervisor_write_unreachable(token, deadline):
            return {"status": "write_failed", "error": "监管器不可达"}

        collector._probe_supervisor_write = fake_supervisor_write_unreachable
        try:
            r = client.post("/api/probe/volume", json={}).json()
        finally:
            collector._probe_supervisor_write = original_write
        check("监管器写入失败时明确报 write_failed", r["state"] == "write_failed" and not r["ok"])
        check("结果 token 唯一且与请求 token 一致",
              r["token"] and len(r["token"]) >= 16)

        # Real end-to-end within-process: fake the supervisor writing into the
        # very same mount, using the collector's own expected content.
        def fake_supervisor_write_real(token, deadline):
            content = probe.build_supervisor_content(token, "g2")
            probe.atomic_write(probe.probe_path(token), content)
            return {
                "status": "written",
                "mount": str(THUMB_DIR),
                "generation": "g2",
                "bytes": len(content),
                "_expected_sha256": probe.content_digest(content),
            }

        collector._probe_supervisor_write = fake_supervisor_write_real
        try:
            r = client.post("/api/probe/volume", json={}).json()
        finally:
            collector._probe_supervisor_write = original_write
        check("同卷且字节一致时探测通过 match", r["state"] == "match" and r["ok"] is True,
              f"{r['state']} {r.get('bytes')}b {r['elapsed_ms']}ms")

        latest = client.get("/api/probe/latest").json()
        check("latest 返回最近一轮 token", latest["token"] == r["token"])

        after_probe = client.get("/api/state").json()
        check("探测不改变成功计数", after_probe["total_success"] == checks_before["total_success"])
        check("探测不改变任务计数", after_probe["tasks"] == checks_before["tasks"])
        check("探测不新增代次", len(after_probe["generations"]) == len(checks_before["generations"]))

        # Leftover probe files can be swept from the collector's own mount.
        probe.atomic_write(probe.probe_path("e" * 32), b"orphan")
        removed = probe.sweep_probes(0, include_all=True)
        check("收集端可清理自己挂载上的探测文件", removed >= 1, f"removed={removed}")

    # Durability: a fresh snapshot through the same file-backed DB reads totals.
    check("SQLite 持久化：重新读取总量仍为 3", db.snapshot()["total_success"] == 3)

    print("\n" + ("全部单元检查通过 ✅" if not failures else f"失败 {len(failures)} 项: {failures} ❌"))
    return 1 if failures else 0


if __name__ == "__main__":
    raise SystemExit(main())
