#!/usr/bin/env python3
"""End-to-end verification for the thumbnail rotation drill.

This script spawns the REAL components as local processes (the same modules
the Docker image runs), drives the complete rotation scenario over HTTP and
asserts every invariant from the task statement:

  1. tasks are claimed and real JPEG thumbnails are produced by worker processes;
  2. duplicate reports never increase the total;
  3. pause freezes /metrics totals while reports are durably staged;
  4. rotation starts a same-name new generation and the old generation drains
     its in-flight delayed tasks and exits cleanly;
  5. resume books the staged tail -> old generation's count is fully caught up;
  6. collector restart continues from booked totals; replayed reports dedupe;
  7. pause state also survives a collector restart.

Run:  .venv/bin/python scripts/e2e_check.py
Exit code 0 = all checks passed.
"""
from __future__ import annotations

import argparse
import json
import os
import re
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx
from PIL import Image

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    sock.close()
    return port


class Checker:
    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[tuple[str, str]] = []

    def check(self, name: str, condition: bool, detail: str = "") -> None:
        if condition:
            self.passed += 1
            print(f"  ✓ {name}" + (f"  [{detail}]" if detail else ""))
        else:
            self.failed.append((name, detail))
            print(f"  ✗ {name}" + (f"  [{detail}]" if detail else ""))


def wait_until(description: str, predicate, timeout: float = 45.0, interval: float = 0.5):
    deadline = time.time() + timeout
    last_error = ""
    while time.time() < deadline:
        try:
            value = predicate()
            if value:
                return value
        except Exception as exc:  # noqa: BLE001
            last_error = repr(exc)
        time.sleep(interval)
    raise TimeoutError(f"timed out waiting for {description}; last error: {last_error}")


def metrics_total(metrics_text: str, worker: str = "thumb-worker") -> int | None:
    w = re.escape(worker)
    m = re.search(
        rf'^thumbnail_success_total{{worker="{w}"}}\s+(\d+)',
        metrics_text,
        re.MULTILINE,
    )
    return int(m.group(1)) if m else None


def metrics_gauge(metrics_text: str, name: str) -> int | None:
    m = re.search(rf"^{name}\s+(\d+)", metrics_text, re.MULTILINE)
    return int(m.group(1)) if m else None


class Stack:
    def __init__(self, tmp: Path, delayed_seconds: float) -> None:
        self.tmp = tmp
        self.data = tmp / "data"
        self.thumb = self.data / "thumbnails"
        self.worker_state = self.data / "worker-state"
        self.logs = tmp / "logs"
        for d in (self.data, self.thumb, self.worker_state, self.logs):
            d.mkdir(parents=True, exist_ok=True)

        self.port = free_port()
        self.sup_port = free_port()
        self.delayed = delayed_seconds
        self.env = os.environ.copy()
        self.env.update(
            {
                "DATA_DIR": str(self.data),
                "THUMB_DIR": str(self.thumb),
                "WORKER_STATE_DIR": str(self.worker_state),
                "DB_PATH": str(self.data / "collector.db"),
                "COLLECTOR_URL": f"http://127.0.0.1:{self.port}",
                "SUPERVISOR_URL": f"http://127.0.0.1:{self.sup_port}",
                "SELF_URL": f"http://127.0.0.1:{self.port}",
                "HOST": "127.0.0.1",
                "PORT": str(self.port),
                "SUPERVISOR_HOST": "127.0.0.1",
                "SUPERVISOR_PORT": str(self.sup_port),
                "WORKER_NAME": "thumb-worker",
                "NORMAL_WORK_SECONDS": "0.3",
                "DELAYED_WORK_SECONDS": str(delayed_seconds),
                "WORKER_THREADS": "2",
                "HEARTBEAT_INTERVAL": "1",
                "POLL_INTERVAL": "0.3",
                "PYTHONUNBUFFERED": "1",
                "PYTHONPATH": ":".join(
                    p for p in (os.environ.get("PYTHONPATH", ""), str(ROOT)) if p
                ),
            }
        )
        self.collector_proc: subprocess.Popen | None = None
        self.collector_log = None
        self.supervisor_proc: subprocess.Popen | None = None
        self.supervisor_log = None
        self.client = httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=15)
        self.sup_client = httpx.Client(
            base_url=f"http://127.0.0.1:{self.sup_port}", timeout=10
        )

    def _spawn(self, module: str, log_path: Path):
        log_f = open(log_path, "ab", buffering=0)
        proc = subprocess.Popen(
            [sys.executable, "-m", module],
            cwd=str(ROOT),
            env=self.env,
            stdout=log_f,
            stderr=subprocess.STDOUT,
            start_new_session=True,
        )
        return proc, log_f

    def start_collector(self, tag: str = "collector") -> None:
        self.collector_proc, self.collector_log = self._spawn(
            "app.collector", self.logs / f"{tag}.log"
        )
        wait_until(
            "collector /api/health",
            lambda: self.client.get("/api/health").status_code == 200,
            timeout=40,
        )

    def start_supervisor(self) -> None:
        self.supervisor_proc, self.supervisor_log = self._spawn(
            "app.supervisor", self.logs / "supervisor.log"
        )
        wait_until(
            "supervisor /health",
            lambda: self.sup_client.get("/health").status_code == 200,
            timeout=40,
        )
        wait_until(
            "g1 worker process alive",
            lambda: any(
                g["id"] == "g1" and g["alive"]
                for g in self.sup_client.get("/state").json()["generations"]
            ),
            timeout=20,
        )

    def stop_collector(self) -> None:
        proc = self.collector_proc
        if proc is None:
            return
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            proc.wait(timeout=15)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
            proc.wait(timeout=10)
        if self.collector_log:
            self.collector_log.close()
        self.collector_proc = None

    def close(self) -> None:
        # Supervisor group owns the worker generations (same process group).
        proc = self.supervisor_proc
        if proc is not None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except ProcessLookupError:
                pass
            try:
                proc.wait(timeout=20)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait(timeout=10)
        self.stop_collector()
        self.client.close()
        self.sup_client.close()

    def log_tails(self) -> str:
        out = []
        for name in ("collector.log", "collector2.log", "supervisor.log"):
            p = self.logs / name
            if p.exists():
                text = p.read_text(errors="replace")[-3000:]
                out.append(f"===== {name} (tail) =====\n{text}")
        # worker output is forwarded into supervisor.log
        return "\n".join(out)


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--keep", action="store_true", help="keep the temp run directory")
    parser.add_argument("--delayed-seconds", type=float, default=3.0)
    args = parser.parse_args()

    tmp = Path(tempfile.mkdtemp(prefix="thumb-e2e-"))
    print(f"[e2e] run directory: {tmp}")
    checker = Checker()
    stack = Stack(tmp, args.delayed_seconds)

    try:
        print("\n== 0. 启动收集端与监管器（真实子进程） ==")
        stack.start_collector()
        stack.start_supervisor()
        state = stack.client.get("/api/state").json()
        checker.check("g1 已在收集端注册", any(g["id"] == "g1" for g in state["generations"]))

        page = stack.client.get("/").text
        checker.check("演练页由 FastAPI 返回且包含标题", "工作进程轮换演练" in page and "btn-rotate" in page)
        metrics = stack.client.get("/metrics").text
        checker.check("/metrics 为 Prometheus 文本且初始总量为 0",
                      "thumbnail_success_total" in metrics and metrics_total(metrics) == 0,
                      f"total={metrics_total(metrics)}")

        print("\n== 1. 派发 3 个普通任务，真实生成缩略图 ==")
        r = stack.client.post("/api/tasks/dispatch",
                              json={"kind": "normal", "count": 3}).json()
        checker.check("派发接口返回 3 个任务", len(r["tasks"]) == 3)

        wait_until("3 normal successes booked",
                   lambda: stack.client.get("/api/state").json()["total_success"] >= 3,
                   timeout=30)
        snap = stack.client.get("/api/state").json()
        checker.check("收集端累计成功 >= 3（g1 从零累计）", snap["total_success"] >= 3,
                      f"total={snap['total_success']}")
        checker.check("3 个任务状态均为 done",
                      snap["tasks"]["done"] >= 3, json.dumps(snap["tasks"], ensure_ascii=False))

        recent = stack.client.get("/api/tasks/recent?limit=10").json()["tasks"]
        done_with_thumb = [t for t in recent if t["status"] == "done" and t.get("thumb_url")]
        checker.check("完成任务都带有缩略图 URL", len(done_with_thumb) >= 3,
                      f"done_with_thumb={len(done_with_thumb)}")

        thumb_files = list(stack.thumb.glob("*.jpg"))
        checker.check("共享目录中存在真实 JPEG 文件", len(thumb_files) >= 3,
                      f"files={len(thumb_files)}")
        if thumb_files:
            with Image.open(thumb_files[0]) as im:
                im.verify()
            checker.check("缩略图可被 Pillow 校验为合法图片", True, thumb_files[0].name)
            url = done_with_thumb[0]["thumb_url"]
            resp = stack.client.get(url)
            checker.check("缩略图经收集端 /thumbnails 可访问",
                          resp.status_code == 200 and resp.headers["content-type"].startswith("image"),
                          f"{resp.status_code} {resp.headers.get('content-type')}")

        print("\n== 2. 幂等：重复上报不多计 ==")
        before = stack.client.get("/api/state").json()
        total_before = before["total_success"]
        ev = before["recent_events"][0]
        dup_resp = stack.client.post("/api/reports", json={
            "event_id": ev["event_id"], "generation": ev["generation"],
            "task_id": ev["task_id"], "seq": ev["seq"],
        }).json()
        checker.check("同 event_id 重发返回 duplicate", dup_resp.get("result") == "duplicate",
                      json.dumps(dup_resp, ensure_ascii=False))
        after = stack.client.get("/api/state").json()
        checker.check("重复上报后总量不变", after["total_success"] == total_before,
                      f"{total_before} -> {after['total_success']}")
        checker.check("dup_hits 被记录", after["duplicate_hits"] >= 1,
                      f"dup_hits={after['duplicate_hits']}")
        redeliver = stack.client.post("/api/debug/redeliver-last", json={}).json()
        checker.check("页面“重发最近一条”按钮链路返回 duplicate",
                      redeliver.get("response", {}).get("result") == "duplicate",
                      json.dumps(redeliver.get("response"), ensure_ascii=False))
        checker.check("重发按钮后总量仍不变",
                      stack.client.get("/api/state").json()["total_success"] == total_before)

        print("\n== 3. 暂停收数：指标冻结、新上报暂存 ==")
        paused = stack.client.post("/api/control/pause", json={"paused": True}).json()
        checker.check("暂停接口确认 paused=true", paused["paused"] is True)
        m_paused = stack.client.get("/metrics").text
        t_frozen = metrics_total(m_paused)
        checker.check("暂停时 /metrics 仍提供已入账总数且冻结", t_frozen == total_before,
                      f"metrics_total={t_frozen} booked_before={total_before}")
        checker.check("metrics 暂停开关=1", metrics_gauge(m_paused, "thumbnail_collection_paused") == 1)

        print("\n== 4. 派发 2 个延时任务，确保被 g1 领走并在途 ==")
        delayed = stack.client.post("/api/tasks/dispatch",
                                    json={"kind": "delayed", "count": 2}).json()["tasks"]
        delayed_ids = {t["id"] for t in delayed}

        def delayed_claimed_by_g1():
            tasks = stack.client.get("/api/tasks/recent?limit=20").json()["tasks"]
            mine = [t for t in tasks if t["id"] in delayed_ids]
            return len(mine) == 2 and all(
                t["status"] == "claimed" and t.get("claimed_by") == "g1" for t in mine
            )
        wait_until("2 delayed tasks claimed by g1", delayed_claimed_by_g1, timeout=15)
        g1_hb = wait_until(
            "g1 heartbeat reports 2 in-flight",
            lambda: next((g for g in stack.client.get("/api/state").json()["generations"]
                          if g["id"] == "g1" and g["in_flight"] >= 2), None),
            timeout=10,
        )
        checker.check("旧代 g1 同时持有 2 个在途延时任务", g1_hb["in_flight"] >= 2,
                      f"in_flight={g1_hb['in_flight']}")

        print("\n== 5. 暂停状态下轮换：g2 接新单，g1 排空后退出 ==")
        rot = stack.client.post("/api/rotate").json()
        checker.check("轮换接口成功并返回新代 g2 / 旧代 g1",
                      rot.get("ok") and rot["supervisor"]["new_generation"] == "g2"
                      and rot["supervisor"]["previous"] == "g1",
                      json.dumps(rot.get("supervisor"), ensure_ascii=False)[:300])

        # New normal tasks should be picked by the replacement generation g2.
        normals = stack.client.post("/api/tasks/dispatch",
                                    json={"kind": "normal", "count": 2}).json()["tasks"]
        normal_ids = {t["id"] for t in normals}

        wait_until(
            "g2 alive in supervisor",
            lambda: any(g["id"] == "g2" and g["alive"]
                        for g in stack.sup_client.get("/state").json()["generations"]),
            timeout=15,
        )
        checker.check("监管器中 g2 进程存活（同名替身接新单）", True)

        def normals_done_by_g2():
            tasks = stack.client.get("/api/tasks/recent?limit=20").json()["tasks"]
            mine = [t for t in tasks if t["id"] in normal_ids]
            return len(mine) == 2 and all(
                t["status"] == "done" and t.get("claimed_by") == "g2" for t in mine
            )
        wait_until("2 new normal tasks done by g2", normals_done_by_g2, timeout=30)
        checker.check("轮换后新普通任务由 g2 完成", True)

        g1_exited = wait_until(
            "g1 drained and exited gracefully",
            lambda: next((g for g in stack.client.get("/api/state").json()["generations"]
                          if g["id"] == "g1" and g["state"] == "exited"
                          and g.get("declared_success") is not None), None),
            timeout=60,
        )
        sup_state = stack.sup_client.get("/state").json()
        g1_sup = next(g for g in sup_state["generations"] if g["id"] == "g1")
        g2_sup = next(g for g in sup_state["generations"] if g["id"] == "g2")
        checker.check("网页数据源显示 g1 状态=已退出且自报最终量=5（3 普通+2 延时）",
                      g1_exited["state"] == "exited" and g1_exited["declared_success"] == 5,
                      f"declared={g1_exited['declared_success']}")
        checker.check("监管器确认 g1 进程已退出、退出码 0",
                      g1_sup["alive"] is False and g1_sup["exit_code"] == 0,
                      f"alive={g1_sup['alive']} rc={g1_sup['exit_code']}")
        checker.check("监管器确认 g2 仍存活", g2_sup["alive"] is True, f"pid={g2_sup['pid']}")

        snap_paused = stack.client.get("/api/state").json()
        g1_row = next(g for g in snap_paused["generations"] if g["id"] == "g1")
        g2_row = next(g for g in snap_paused["generations"] if g["id"] == "g2")
        checker.check("暂停期间 g1 最后 2 件延时成功处于暂存、尚未补齐",
                      g1_row["booked"] == 3 and g1_row["staged_count"] == 2
                      and g1_row["caught_up"] is False,
                      f"booked={g1_row['booked']} staged={g1_row['staged_count']} caught={g1_row['caught_up']}")
        checker.check("g2 的 2 件新成功同样暂存", g2_row["booked"] == 0 and g2_row["staged_count"] == 2,
                      f"booked={g2_row['booked']} staged={g2_row['staged_count']}")
        m_still_frozen = stack.client.get("/metrics").text
        checker.check("轮换+旧代退出期间 /metrics 总量仍冻结在暂停前值",
                      metrics_total(m_still_frozen) == total_before,
                      f"metrics={metrics_total(m_still_frozen)} before={total_before}")

        print("\n== 6. 恢复收数：补齐旧代最后的成功量 ==")
        resume = stack.client.post("/api/control/pause", json={"paused": False}).json()
        checker.check("恢复接口报告本次补齐 4 条暂存", resume["applied_on_resume"] == 4,
                      f"applied={resume['applied_on_resume']}")

        g1_caught = wait_until(
            "g1 caught up after resume",
            lambda: next((g for g in stack.client.get("/api/state").json()["generations"]
                          if g["id"] == "g1" and g["caught_up"] is True), None),
            timeout=15,
        )
        checker.check("网页代次状态显示旧进程计数已补齐（booked==declared==5）",
                      g1_caught["booked"] == 5 and g1_caught["declared_success"] == 5
                      and g1_caught["staged_count"] == 0,
                      f"booked={g1_caught['booked']} declared={g1_caught['declared_success']}")

        final_snap = stack.client.get("/api/state").json()
        checker.check("全局累计 = 3(暂停前) + 2(g1延时) + 2(g2普通) = 7",
                      final_snap["total_success"] == 7, f"total={final_snap['total_success']}")
        m_resumed = stack.client.get("/metrics").text
        checker.check("/metrics 总量与入账总数一致 = 7", metrics_total(m_resumed) == 7,
                      f"metrics={metrics_total(m_resumed)}")
        g2_final = next(g for g in final_snap["generations"] if g["id"] == "g2")
        checker.check("g2 本代从零累计到 2", g2_final["booked"] == 2, f"g2 booked={g2_final['booked']}")

        print("\n== 7. 旧代退出后的迟到/重复上报仍不多计 ==")
        delayed_id_sample = sorted(delayed_ids)[0]
        late_event_id = f"g1:{delayed_id_sample}:success"
        late_resp = stack.client.post("/api/reports", json={
            "event_id": late_event_id, "generation": "g1", "task_id": delayed_id_sample, "seq": 4,
        }).json()
        checker.check("旧代退出后重发其最后事件 -> duplicate",
                      late_resp.get("result") == "duplicate", json.dumps(late_resp, ensure_ascii=False))
        checker.check("迟到重发后总量仍为 7",
                      stack.client.get("/api/state").json()["total_success"] == 7)

        print("\n== 8. 收集端重启：接着已入账量算，补发不重复入账 ==")
        stack.stop_collector()
        wait_until(
            "collector port closed",
            lambda: _port_closed(stack.port), timeout=10,
        )
        stack.start_collector(tag="collector2")
        restarted = stack.client.get("/api/state").json()
        checker.check("重启后总量续算为 7（SQLite 持久化）",
                      restarted["total_success"] == 7, f"total={restarted['total_success']}")
        m_after_restart = stack.client.get("/metrics").text
        checker.check("重启后 /metrics 立即给出总量 7", metrics_total(m_after_restart) == 7)
        checker.check("重启后两代记录与 g1 补齐状态仍在",
                      any(g["id"] == "g1" and g["caught_up"] is True for g in restarted["generations"])
                      and any(g["id"] == "g2" for g in restarted["generations"]))

        # Replay every event visible in the feed through the ingestion endpoint.
        feed = restarted["recent_events"]
        replay_results = []
        for ev in feed:
            rr = stack.client.post("/api/reports", json={
                "event_id": ev["event_id"], "generation": ev["generation"],
                "task_id": ev["task_id"], "seq": ev["seq"],
            }).json()
            replay_results.append(rr.get("result"))
        checker.check(f"重放最近 {len(feed)} 条上报全部幂等命中 duplicate",
                      all(r == "duplicate" for r in replay_results) and len(feed) > 0,
                      f"results={set(replay_results)}")
        after_replay = stack.client.get("/api/state").json()
        checker.check("补发/重放后总量仍为 7，未重复入账",
                      after_replay["total_success"] == 7, f"total={after_replay['total_success']}")

        print("\n== 9. 暂停开关状态同样持久化 ==")
        stack.client.post("/api/control/pause", json={"paused": True})
        stack.stop_collector()
        wait_until("collector port closed (2)", lambda: _port_closed(stack.port), timeout=10)
        stack.start_collector(tag="collector3")
        health = stack.client.get("/api/health").json()
        checker.check("重启后暂停状态保持", health.get("paused") is True, json.dumps(health))
        m_persist_pause = stack.client.get("/metrics").text
        checker.check("重启后 /metrics 暂停开关=1 且总量仍为 7",
                      metrics_gauge(m_persist_pause, "thumbnail_collection_paused") == 1
                      and metrics_total(m_persist_pause) == 7)
        resume2 = stack.client.post("/api/control/pause", json={"paused": False}).json()
        checker.check("再次恢复无新增暂存（applied_on_resume=0）且总量仍 7",
                      resume2["applied_on_resume"] == 0
                      and stack.client.get("/api/state").json()["total_success"] == 7)

        print("\n== 10. 检查出图卷：同卷应通过且不动计数 ==")
        before_probe = stack.client.get("/api/state").json()
        pr = stack.client.post("/api/probe/volume", json={}).json()
        checker.check("同卷探测通过（W 写、C 读字节一致）",
                      pr["state"] == "match" and pr["ok"] is True,
                      json.dumps({k: pr.get(k) for k in ("state", "elapsed_ms", "error")},
                                 ensure_ascii=False))
        checker.check("探测在 5 秒预算内返回", pr["elapsed_ms"] <= 5000,
                      f"elapsed={pr['elapsed_ms']}ms")
        pr2 = stack.client.post("/api/probe/volume", json={}).json()
        checker.check("立即重试得到新一轮 token 且仍通过",
                      pr2["token"] != pr["token"] and pr2["state"] == "match")
        after_probe = stack.client.get("/api/state").json()
        checker.check("探测不改变成功计数与任务计数",
                      after_probe["total_success"] == before_probe["total_success"]
                      and after_probe["tasks"] == before_probe["tasks"],
                      f"total={after_probe['total_success']}")

        print("\n== 11. 图片产物核对 ==")
        files = list(stack.thumb.glob("*.jpg"))
        checker.check("全部任务的缩略图文件落盘（3+2+2=7）", len(files) == 7, f"jpg count={len(files)}")
        for f in files:
            with Image.open(f) as im:
                assert im.size == (192, 144), f"{f.name} size {im.size}"
        checker.check("7 张缩略图尺寸均为 192x144", True)

    except Exception as exc:  # noqa: BLE001
        print(f"\n[E2E] 场景异常中止: {type(exc).__name__}: {exc}")
        print(stack.log_tails())
        checker.failed.append(("scenario exception", repr(exc)))
    finally:
        stack.close()
        if args.keep:
            print(f"[e2e] --keep 保留运行目录: {tmp}")
        else:
            # Keep the directory on failure for diagnosis; remove on full success.
            if not checker.failed:
                import shutil
                shutil.rmtree(tmp, ignore_errors=True)
                print(f"[e2e] 全部通过，已清理临时目录 {tmp}")
            else:
                print(f"[e2e] 存在失败，保留运行目录供排查: {tmp}")

    print("\n" + "=" * 64)
    print(f"通过 {checker.passed} 项检查，失败 {len(checker.failed)} 项")
    for name, detail in checker.failed:
        print(f"  FAIL: {name} {detail}")
    print("=" * 64)
    return 1 if checker.failed else 0


def _port_closed(port: int) -> bool:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    sock.settimeout(0.5)
    try:
        sock.connect(("127.0.0.1", port))
        return False
    except OSError:
        return True
    finally:
        sock.close()


if __name__ == "__main__":
    raise SystemExit(main())
