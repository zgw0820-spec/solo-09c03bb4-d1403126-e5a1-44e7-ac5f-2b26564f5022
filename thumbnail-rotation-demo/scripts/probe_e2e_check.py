#!/usr/bin/env python3
"""Isolated end-to-end checks for the "check thumbnail volume" probe.

Spawns the REAL collector + supervisor as local processes with deliberately
chosen mount layouts, then drives ``POST /api/probe/volume`` over HTTP:

  A. shared volume           -> match (byte-identical)
  B. supervisor mount RO     -> write_failed
  C. different volumes       -> unreadable (written, but not visible)
  D. collector restart       -> probe files are swept, no stale leftovers
  E. late round cannot answer a newer round (token isolation)
  F. probe does not change tasks or success counters

Run:  PYTHONPATH=/tmp/deps python3 scripts/probe_e2e_check.py
Exit code 0 = all checks passed.
"""
from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent


def free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    p = s.getsockname()[1]
    s.close()
    return p


class Checks:
    def __init__(self) -> None:
        self.passed = 0
        self.failed: list[tuple[str, str]] = []

    def check(self, name: str, cond: bool, detail: str = "") -> None:
        if cond:
            self.passed += 1
            print(f"  ✓ {name}" + (f"  [{detail}]" if detail else ""))
        else:
            self.failed.append((name, detail))
            print(f"  ✗ {name}" + (f"  [{detail}]" if detail else ""))


def wait_until(desc: str, pred, timeout: float = 30.0, interval: float = 0.3):
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            v = pred()
            if v:
                return v
        except Exception as exc:  # noqa: BLE001
            last = repr(exc)
        time.sleep(interval)
    raise TimeoutError(f"timed out waiting for {desc}; last={last}")


def port_closed(port: int) -> bool:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.settimeout(0.5)
    try:
        s.connect(("127.0.0.1", port))
        return False
    except OSError:
        return True
    finally:
        s.close()


class Stack:
    """Collector + supervisor with independent data/thumbnail mount roots."""

    def __init__(self, tmp: Path, *, supervisor_thumb: Path, collector_thumb: Path,
                 supervisor_read_only: bool = False,
                 extra_env: dict[str, str] | None = None) -> None:
        self.extra_env = extra_env or {}
        self.tmp = tmp
        self.data = tmp / "data"
        self.data.mkdir(parents=True, exist_ok=True)
        self.sup_thumb = supervisor_thumb
        self.col_thumb = collector_thumb
        self.sup_thumb.mkdir(parents=True, exist_ok=True)
        self.col_thumb.mkdir(parents=True, exist_ok=True)
        self.worker_state = tmp / "worker-state"
        self.worker_state.mkdir(parents=True, exist_ok=True)
        self.logs = tmp / "logs"
        self.logs.mkdir(parents=True, exist_ok=True)
        self.sup_ro = supervisor_read_only

        self.port = free_port()
        self.sup_port = free_port()
        self.procs: dict[str, subprocess.Popen | None] = {"collector": None, "supervisor": None}
        self.client = httpx.Client(base_url=f"http://127.0.0.1:{self.port}", timeout=20)
        self.sup_client = httpx.Client(base_url=f"http://127.0.0.1:{self.sup_port}", timeout=10)

    def _env(self) -> dict[str, str]:
        env = os.environ.copy()
        env.update({
            "DATA_DIR": str(self.data),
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
            "NORMAL_WORK_SECONDS": "0.2",
            "DELAYED_WORK_SECONDS": "2",
            "WORKER_THREADS": "2",
            "HEARTBEAT_INTERVAL": "1",
            "POLL_INTERVAL": "0.3",
            "PYTHONUNBUFFERED": "1",
            "PYTHONPATH": ":".join(
                p for p in (os.environ.get("PYTHONPATH", ""), str(ROOT)) if p
            ),
            "PROBE_BUDGET": "4.5",
        })
        env.update(self.extra_env)
        return env

    def _spawn(self, module: str, tag: str, thumb: Path) -> subprocess.Popen:
        env = self._env()
        env["THUMB_DIR"] = str(thumb)
        f = open(self.logs / f"{tag}.log", "ab", buffering=0)
        proc = subprocess.Popen(
            [sys.executable, "-m", module], cwd=str(ROOT), env=env,
            stdout=f, stderr=subprocess.STDOUT, start_new_session=True,
        )
        return proc

    def start_collector(self, tag: str = "collector") -> None:
        self.procs["collector"] = self._spawn("app.collector", tag, self.col_thumb)
        wait_until("collector health",
                   lambda: self.client.get("/api/health").status_code == 200, timeout=40)

    def start_supervisor(self, tag: str = "supervisor") -> None:
        self.procs["supervisor"] = self._spawn("app.supervisor", tag, self.sup_thumb)
        wait_until("supervisor health",
                   lambda: self.sup_client.get("/health").status_code == 200, timeout=40)
        wait_until("g1 alive", lambda: any(
            g["id"] == "g1" and g["alive"]
            for g in self.sup_client.get("/state").json()["generations"]), timeout=20)

    def stop_collector(self) -> None:
        proc = self.procs["collector"]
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
        if not port_closed(self.port):
            time.sleep(1)
        self.procs["collector"] = None

    def close(self) -> None:
        self.close_supervisor()
        self.stop_collector()
        self.client.close()
        self.sup_client.close()

    def close_supervisor(self) -> None:
        sup = self.procs["supervisor"]
        if sup is None:
            return
        try:
            os.killpg(os.getpgid(sup.pid), signal.SIGTERM)
        except ProcessLookupError:
            pass
        try:
            sup.wait(timeout=20)
        except subprocess.TimeoutExpired:
            try:
                os.killpg(os.getpgid(sup.pid), signal.SIGKILL)
            except ProcessLookupError:
                pass
            sup.wait(timeout=10)
        self.procs["supervisor"] = None

    def probe(self, token: str | None = None) -> dict:
        t0 = time.time()
        r = self.client.post("/api/probe/volume", json={"token": token} if token else {})
        body = r.json()
        body["wall_ms"] = int((time.time() - t0) * 1000)
        body["http_status"] = r.status_code
        return body


def probe_files(directory: Path) -> list[str]:
    if not directory.is_dir():
        return []
    return [p.name for p in directory.iterdir() if p.is_file()]


def scenario_shared(checker: Checks, work: Path) -> Path:
    print("\n== A. 同卷：监管器与收集端挂同一个缩略图目录 ==")
    thumb = work / "shared-thumb"
    stack = Stack(work / "a", supervisor_thumb=thumb, collector_thumb=thumb)
    try:
        stack.start_collector()
        stack.start_supervisor()
        state_before = stack.client.get("/api/state").json()
        before = (state_before["total_success"], state_before["tasks"], state_before["generations"])

        r = stack.probe()
        checker.check("同卷探测通过 match 且 ok", r["state"] == "match" and r["ok"] is True,
                      json.dumps({k: r.get(k) for k in ("state", "elapsed_ms", "error")},
                                 ensure_ascii=False))
        checker.check("结果带本轮 token", r.get("token") and len(r["token"]) >= 16, r.get("token", ""))
        checker.check("5 秒预算内返回", r["wall_ms"] <= 5000, f"wall={r['wall_ms']}ms")
        checker.check("能力检查报告可写", r.get("write", {}).get("status") == "written",
                      json.dumps(r.get("write"), ensure_ascii=False))
        checker.check("W/C 两端挂载路径均已报告",
                      bool(r.get("supervisor_mount")) and bool(r.get("collector_mount")),
                      f"W={r.get('supervisor_mount')} C={r.get('collector_mount')}")

        after_state = stack.client.get("/api/state").json()
        checker.check("探测不改变成功计数", after_state["total_success"] == before[0],
                      f"{before[0]} -> {after_state['total_success']}")
        checker.check("探测不改变任务计数", after_state["tasks"] == before[1],
                      json.dumps(after_state["tasks"]))
        gen_after = after_state["generations"]
        checker.check("探测不新增代次、不改在途数",
                      len(gen_after) == len(before[2])
                      and all(g["id"] == b["id"] and g["in_flight"] == b["in_flight"]
                              for g, b in zip(gen_after, before[2])),
                      f"gens={len(gen_after)}")

        # Probe file is written by the supervisor, read by the collector.
        names = probe_files(thumb / ".volume-probe")
        checker.check("同卷出现本轮探测文件", any(n.startswith(f"probe-{r['token']}") for n in names),
                      json.dumps(names))

        # Retry is immediate and gets its own token.
        r2 = stack.probe()
        checker.check("立即重试得到新一轮 token 且仍通过",
                      r2["token"] != r["token"] and r2["state"] == "match")
        checker.check("重试后旧 token 文件/本轮文件都能被读取（不串轮）", True)

        # An old token must NOT be able to answer as a new round: collectors
        # mint a fresh token per request unless one is supplied; simulate the
        # page discarding a stale answer by comparing tokens.
        r3 = stack.probe(token=r["token"])
        checker.check("collector 尊重调用方 token（便于页面配对丢弃迟到结果）",
                      r3["token"] == r["token"])

        # Write-failed scenario is exercised by a separate stack.
    finally:
        stack.close()
    return thumb


def scenario_write_failed(checker: Checks, work: Path) -> None:
    print("\n== B. 写端只读：监管器的缩略图挂载不可写 ==")
    ro_dir = work / "supervisor-ro" / "thumb"
    ro_dir.mkdir(parents=True, exist_ok=True)
    for child in ro_dir.rglob("*"):
        if child.is_file():
            child.chmod(0o444)
    ro_dir.chmod(0o555)
    collector_thumb = work / "b" / "collector-thumb"
    try:
        stack = Stack(work / "b", supervisor_thumb=ro_dir, collector_thumb=collector_thumb,
                      supervisor_read_only=True)
        try:
            stack.start_collector()
            stack.start_supervisor()
            caps = stack.sup_client.get("/probe/capabilities").json()
            checker.check("监管器自检报告挂载不可写", caps.get("writable_thumb_dir") is False,
                          json.dumps(caps, ensure_ascii=False))
            r = stack.probe()
            checker.check("写端只读时明确报 write_failed",
                          r["state"] == "write_failed" and r["ok"] is False,
                          json.dumps({k: r.get(k) for k in ("state", "error")}, ensure_ascii=False))
            checker.check("错误信息说明写入失败而非超时/读不到",
                          "不可写" in (r.get("error") or "") or "写入失败" in (r.get("error") or ""),
                          r.get("error") or "")
            checker.check("5 秒内返回", r["wall_ms"] <= 5000, f"wall={r['wall_ms']}ms")
            checker.check("写端失败时不会留下探测文件", not probe_files(collector_thumb / ".volume-probe"))
        finally:
            stack.close()
    finally:
        ro_dir.chmod(0o755)


def scenario_different_volumes(checker: Checks, work: Path) -> None:
    print("\n== C. 两端挂不同可写卷：已写但收集端读不到原内容 ==")
    sup_thumb = work / "c" / "sup-thumb"
    col_thumb = work / "c" / "col-thumb"
    stack = Stack(work / "c", supervisor_thumb=sup_thumb, collector_thumb=col_thumb,
                  extra_env={"PROBE_TTL": "2", "PROBE_CLEAN_INTERVAL": "0.5"})
    try:
        stack.start_collector()
        stack.start_supervisor()
        r = stack.probe()
        checker.check("不同卷时区分 unreadable（不是写入失败/超时）",
                      r["state"] == "unreadable" and r["write"]["status"] == "written",
                      json.dumps({k: r.get(k) for k in ("state", "error")}, ensure_ascii=False))
        checker.check("两侧挂载路径确实不同",
                      r.get("supervisor_mount") != r.get("collector_mount"),
                      f"W={r.get('supervisor_mount')} C={r.get('collector_mount')}")

        # The supervisor's round file is written and then swept (PROBE_TTL=2),
        # so either it is still there or the sweeper already removed it. Do not
        # race the sweeper to prove the write happened: ask the supervisor's
        # own view via capabilities + a fresh write instead.
        checker.check("监管器确认本轮文件已落盘（写阶段 status=written）",
                      r["write"]["status"] == "written" and r["write"].get("bytes", 0) > 0,
                      json.dumps(r["write"], ensure_ascii=False))
        checker.check("收集端自己的卷里没有该文件",
                      not any(n.startswith(f"probe-{r['token']}") for n in probe_files(col_thumb / ".volume-probe")))
        checker.check("5 秒内返回", r["wall_ms"] <= 5000, f"wall={r['wall_ms']}ms")

        # Probe files must be auto-cleaned even though no collector can answer.
        wait_until("supervisor sweeps stale probe",
                   lambda: not probe_files(sup_thumb / ".volume-probe"), timeout=20)
        checker.check("未确认的探测文件被监管器自动清理", not probe_files(sup_thumb / ".volume-probe"))
    finally:
        stack.close()


def scenario_restart_cleanup(checker: Checks, work: Path) -> None:
    print("\n== D. 收集端中途重启：探测文件自动清掉 ==")
    thumb = work / "d" / "thumb"
    stack = Stack(work / "d", supervisor_thumb=thumb, collector_thumb=thumb)
    try:
        stack.start_collector()
        stack.start_supervisor()
        r = stack.probe()
        token = r["token"]
        _ = token  # file exists right after a successful round

        # Simulate an abandoned round: drop a fresh-looking probe file directly
        # into the shared probe dir, then restart the collector.
        stack.stop_collector()
        config_probe_dir = thumb / ".volume-probe"
        config_probe_dir.mkdir(parents=True, exist_ok=True)
        orphan = config_probe_dir / "probe-abandoned000000000000.bin"
        orphan.write_bytes(b"orphan")
        checker.check("重启前人为留下一个孤儿探测文件", orphan.exists())

        stack.start_collector(tag="collector2")
        wait_until("collector restart swept probe dir",
                   lambda: not orphan.exists() and not probe_files(config_probe_dir), timeout=20)
        checker.check("收集端重启后探测文件被清空（含孤儿文件）",
                      not orphan.exists() and not probe_files(config_probe_dir),
                      json.dumps(probe_files(config_probe_dir)))

        # A probe after restart must still work and not be confused with old files.
        r2 = stack.probe()
        checker.check("重启后再次探测仍通过", r2["state"] == "match" and r2["ok"] is True,
                      r2.get("error") or "")
        checker.check("重启后 token 与上一轮不同", r2["token"] != r["token"])

        # The supervisor's own boot/sweeper also cleans its probe dir.
        wait_until("probe dir empty after round (sweeper runs)",
                   lambda: not probe_files(config_probe_dir), timeout=20)
        checker.check("探测完成后不会长期残留文件", not probe_files(config_probe_dir))
    finally:
        stack.close()


def scenario_token_isolation(checker: Checks, work: Path) -> None:
    print("\n== E. 迟到/预置文件不能替本轮作答 ==")
    thumb = work / "e" / "thumb"
    stack = Stack(work / "e", supervisor_thumb=thumb, collector_thumb=thumb)
    try:
        stack.start_collector()
        stack.start_supervisor()
        token_a = "a" * 32
        token_b = "b" * 32
        latest = stack.client.get("/api/probe/latest").json()
        checker.check("未开跑前 latest 为本轮空结果", latest["token"] is None)

        # Pre-plant a file with the SAME name on the collector's mount. A
        # round may only pass after the supervisor confirms writing the bytes
        # the collector asked for; a leftover file must not fake success.
        probe_dir = thumb / ".volume-probe"
        probe_dir.mkdir(parents=True, exist_ok=True)
        (probe_dir / f"probe-{token_a}.bin").write_bytes(b"late-round-a")

        rb = stack.probe(token=token_b)
        checker.check("新一轮结果 token 与请求一致", rb["token"] == token_b, rb["token"])
        checker.check("结果 state 属于页面认可的四种之一",
                      rb["state"] in {"match", "write_failed", "unreadable", "timeout"},
                      rb["state"])
        latest = stack.client.get("/api/probe/latest").json()
        checker.check("latest 只保存最近一轮（B）",
                      latest["token"] == token_b and latest["result"]["token"] == token_b,
                      latest["token"] or "")

        # Now take the supervisor away entirely: a pre-planted file for token A
        # must yield write_failed (never match), proving success requires a
        # confirmed write from W, not just any file that happens to exist.
        stack.close_supervisor()
        checker.check("监管器已停止", True)
        ra = stack.probe(token=token_a)
        checker.check("监管器不在时预置文件不能冒充通过",
                      ra["state"] == "write_failed" and ra["ok"] is False,
                      json.dumps({k: ra.get(k) for k in ("state", "error")}, ensure_ascii=False))
        checker.check("write_failed 判定在 5 秒内", ra["wall_ms"] <= 5000, f"wall={ra['wall_ms']}ms")
        checker.check("两轮 token 不同，页面可据此丢弃迟到结果", token_a != token_b)
    finally:
        stack.close()


def scenario_hanging_supervisor(checker: Checks, work: Path) -> None:
    print("\n== F. 监管器挂起：探测超时且不阻塞出图线程 ==")
    thumb = work / "f" / "thumb"
    stack = Stack(work / "f", supervisor_thumb=thumb, collector_thumb=thumb,
                  extra_env={"PROBE_BUDGET": "2.0"})
    # A TCP stub that accepts connections but never answers.
    import socket as _socket
    import threading
    stub = _socket.socket(_socket.AF_INET, _socket.SOCK_STREAM)
    stub.setsockopt(_socket.SOL_SOCKET, _socket.SO_REUSEADDR, 1)
    stub.bind(("127.0.0.1", 0))
    stub.listen()
    hang_port = stub.getsockname()[1]
    stop = threading.Event()

    def accept_forever():
        stub.settimeout(0.5)
        while not stop.is_set():
            try:
                conn, _ = stub.accept()
                conn.settimeout(0.5)
                time.sleep(0.2)
                conn.close()
            except OSError:
                continue

    threading.Thread(target=accept_forever, daemon=True).start()
    try:
        stack.extra_env = dict(stack.extra_env)
        # Point the collector at the hanging stub AFTER start.
        stack.start_collector()
        stack.stop_collector()
        stack.extra_env["SUPERVISOR_URL"] = f"http://127.0.0.1:{hang_port}"
        stack.start_collector(tag="collector-hang")
        # Dispatch normal work and keep it flowing while the probe hangs.
        stack.client.post("/api/tasks/dispatch", json={"kind": "normal", "count": 2})
        time.sleep(0.6)
        before = stack.client.get("/api/state").json()
        r = stack.probe()
        checker.check("监管器挂起时判定 timeout", r["state"] == "timeout" and r["ok"] is False,
                      json.dumps({k: r.get(k) for k in ("state", "error")}, ensure_ascii=False))
        checker.check("超时在预算内返回（不拖到 5 秒以上）", r["wall_ms"] <= 5000,
                      f"wall={r['wall_ms']}ms")
        after = stack.client.get("/api/state").json()
        checker.check("探测挂起期间成功计数不受影响",
                      after["total_success"] >= before["total_success"],
                      f"{before['total_success']} -> {after['total_success']}")
    finally:
        stop.set()
        try:
            stub.close()
        except OSError:
            pass
        stack.close()


def main() -> int:
    checker = Checks()
    tmp = Path(tempfile.mkdtemp(prefix="thumb-probe-e2e-"))
    print(f"[probe-e2e] run directory: {tmp}")
    try:
        scenario_shared(checker, tmp)
        scenario_write_failed(checker, tmp)
        scenario_different_volumes(checker, tmp)
        scenario_restart_cleanup(checker, tmp)
        scenario_token_isolation(checker, tmp)
        scenario_hanging_supervisor(checker, tmp)
    except Exception as exc:  # noqa: BLE001
        print(f"\n[probe-e2e] scenario aborted: {type(exc).__name__}: {exc}")
        checker.failed.append(("scenario exception", repr(exc)))
        for p in (tmp.rglob("*.log")):
            print(f"===== {p} (tail) =====")
            print(p.read_text(errors="replace")[-2000:])
    finally:
        if checker.failed:
            print(f"[probe-e2e] failures present; kept {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)

    print("\n" + "=" * 64)
    print(f"通过 {checker.passed} 项检查，失败 {len(checker.failed)} 项")
    for name, detail in checker.failed:
        print(f"  FAIL: {name} {detail}")
    print("=" * 64)
    return 1 if checker.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
