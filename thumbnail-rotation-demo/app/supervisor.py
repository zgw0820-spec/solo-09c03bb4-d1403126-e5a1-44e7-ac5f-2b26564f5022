"""Worker generation supervisor.

Runs inside the ``worker`` Compose service (or as a plain local process).
At boot it starts generation ``g<seq>`` of the SAME logical worker name.
``POST /rotate`` starts the next generation first (the same-name stand-in
takes new tasks immediately) and then sends SIGTERM to the previous one,
which stops claiming and drains its in-flight thumbnails.

The sequence counter is persisted so a supervisor/container restart never
reuses a generation id that already exists in the collector database.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

from . import config, probe


class GenerationSupervisor:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.generations: dict[str, dict[str, Any]] = {}
        self.current_id: str | None = None
        self.boot_id = uuid.uuid4().hex[:8]
        self.state_file = config.WORKER_STATE_DIR / "supervisor_state.json"
        config.WORKER_STATE_DIR.mkdir(parents=True, exist_ok=True)
        self.next_seq = self._load_seq()
        self.thumb_dir = config.THUMB_DIR
        self.probe_dir = config.PROBE_DIR
        self.serve_probe = True

    # ------------------------------------------------------------ seq state

    def _load_seq(self) -> int:
        try:
            data = json.loads(self.state_file.read_text(encoding="utf-8"))
            return max(1, int(data.get("next_seq", 1)))
        except Exception:
            return 1

    def _save_seq(self) -> None:
        tmp = self.state_file.with_name("supervisor_state.tmp")
        tmp.write_text(
            json.dumps({"next_seq": self.next_seq, "boot_id": self.boot_id}, indent=2),
            encoding="utf-8",
        )
        tmp.replace(self.state_file)

    # ------------------------------------------------------------ volume probe

    def probe_capabilities(self) -> dict[str, Any]:
        """Re-verify the live writability of OUR own thumbnail mount."""
        info: dict[str, Any] = {
            "ok": True,
            "serve_probe": self.serve_probe,
            "thumb_dir": str(self.thumb_dir),
            "probe_dir": str(self.probe_dir),
            "current_id": self.current_id,
            "writable_thumb_dir": False,
            "error": None,
        }
        if not self.serve_probe:
            info["error"] = "监管器未启用出图卷探测"
            return info
        try:
            self.probe_dir.mkdir(parents=True, exist_ok=True)
            probe_file = self.probe_dir / f"cap-{uuid.uuid4().hex[:8]}.tmp"
            probe_file.write_bytes(b"cap")
            probe_file.unlink()
            info["writable_thumb_dir"] = True
        except OSError as exc:
            info["error"] = f"缩略图挂载不可写: {exc}"
        return info

    def write_probe(self, token: str, filename: str, content_b64: str) -> dict[str, Any]:
        """Write the round file into the supervisor's own thumbnail mount."""
        if not self.serve_probe:
            return {"ok": False, "error": "监管器未启用出图卷探测"}
        if not probe.TOKEN_RE.match(token or ""):
            return {"ok": False, "error": "非法探测 token"}
        expected = probe.probe_filename(token)
        if filename != expected:
            return {"ok": False, "error": "探测文件名与 token 不匹配"}
        try:
            content = base64.b64decode(content_b64, validate=True)
        except Exception:
            return {"ok": False, "error": "探测内容不是合法 base64"}
        if len(content) > probe.MAX_CONTENT_BYTES:
            return {"ok": False, "error": "探测内容过大"}
        path = self.probe_dir / expected
        try:
            probe.atomic_write(path, content)
            written = path.read_bytes()
        except OSError as exc:
            return {
                "ok": False,
                "error": f"写入失败: {exc}",
                "mount": str(self.thumb_dir),
            }
        if written != content:
            return {
                "ok": False,
                "error": "写入后回读的字节不一致",
                "mount": str(self.thumb_dir),
            }
        print(
            f"[supervisor] probe {token[:8]}… written to {path} "
            f"({len(content)} bytes, generation={self.current_id})",
            flush=True,
        )
        return {
            "ok": True,
            "token": token,
            "mount": str(self.thumb_dir),
            "path": str(path),
            "bytes": len(content),
            "content_sha256": hashlib.sha256(written).hexdigest(),
            "generation": self.current_id,
        }

    def reset_probes(self, include_fresh: bool = False) -> int:
        """Delete probe leftovers from the supervisor's own mount."""
        removed = probe.sweep_probes(0, include_all=True) if include_fresh else \
            probe.sweep_probes(config.PROBE_TTL)
        if removed:
            print(f"[supervisor] removed {removed} stale probe file(s)", flush=True)
        return removed

    def probe_cleaner_loop(self, stop: threading.Event) -> None:
        """Periodically sweep leftovers, so an abandoned round (collector
        restart mid-probe) never leaves files behind for more than PROBE_TTL."""
        while not stop.wait(config.PROBE_CLEAN_INTERVAL):
            try:
                self.reset_probes()
            except Exception as exc:  # noqa: BLE001
                print(f"[supervisor] probe cleanup error: {exc}", flush=True)
    # ------------------------------------------------------------ process mgmt

    def start_generation(self, seq: int) -> dict[str, Any]:
        gid = f"g{seq}"
        env = os.environ.copy()
        env["GENERATION"] = gid
        env["PYTHONUNBUFFERED"] = "1"

        proc = subprocess.Popen(
            [sys.executable, "-m", "app.worker", "--generation", gid],
            cwd=str(config.PROJECT_ROOT),
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            bufsize=1,
            start_new_session=False,
        )
        info: dict[str, Any] = {
            "id": gid,
            "seq": seq,
            "pid": proc.pid,
            "proc": proc,
            "alive": True,
            "exit_code": None,
            "started_at": time.time(),
            "stopped_at": None,
            "stop_requested": False,
        }
        with self.lock:
            self.generations[gid] = info

        threading.Thread(
            target=self._forward_output, args=(proc, gid), name=f"log-{gid}", daemon=True
        ).start()
        threading.Thread(
            target=self._reap, args=(proc, gid), name=f"reap-{gid}", daemon=True
        ).start()
        print(
            f"[supervisor] boot={self.boot_id} started {gid} pid={proc.pid} "
            f"worker_name={config.WORKER_NAME}",
            flush=True,
        )
        return info

    def _forward_output(self, proc: subprocess.Popen, gid: str) -> None:
        try:
            assert proc.stdout is not None
            for line in proc.stdout:
                print(f"[{gid}] {line.rstrip()}", flush=True)
        except Exception as exc:  # pragma: no cover
            print(f"[supervisor] log forwarding for {gid} stopped: {exc}", flush=True)

    def _reap(self, proc: subprocess.Popen, gid: str) -> None:
        rc = proc.wait()
        with self.lock:
            info = self.generations.get(gid)
            if info is not None:
                info["alive"] = False
                info["exit_code"] = rc
                info["stopped_at"] = time.time()
        print(f"[supervisor] generation {gid} exited with code {rc}", flush=True)

    def boot_first(self) -> None:
        with self.lock:
            seq = self.next_seq
            info = self.start_generation(seq)
            self.next_seq = seq + 1
            self._save_seq()
            self.current_id = info["id"]

    def rotate(self) -> dict[str, Any]:
        """Start a replacement generation, then gracefully retire the current."""
        with self.lock:
            previous_id = self.current_id
            seq = self.next_seq
            self.next_seq = seq + 1
            self._save_seq()

            new_info = self.start_generation(seq)
            new_id = new_info["id"]
            self.current_id = new_id

            previous = self.generations.get(previous_id) if previous_id else None
            if previous is not None and previous["alive"] and not previous["stop_requested"]:
                previous["stop_requested"] = True
                try:
                    previous["proc"].terminate()  # SIGTERM: graceful drain
                    print(
                        f"[supervisor] sent SIGTERM to old generation {previous_id} "
                        f"pid={previous['pid']} (draining in-flight tasks)",
                        flush=True,
                    )
                except Exception as exc:
                    print(f"[supervisor] failed to signal {previous_id}: {exc}", flush=True)

            return {
                "ok": True,
                "boot_id": self.boot_id,
                "new_generation": new_id,
                "previous": previous_id,
                "generations": self.public_state_locked()["generations"],
            }

    def shutdown_all(self) -> None:
        with self.lock:
            for info in self.generations.values():
                if info["alive"] and not info["stop_requested"]:
                    info["stop_requested"] = True
                    try:
                        info["proc"].terminate()
                    except Exception:
                        pass

        def force_kill_after_grace() -> None:
            time.sleep(config.DRAIN_TIMEOUT + config.DELAYED_WORK_SECONDS + 10)
            with self.lock:
                for info in self.generations.values():
                    if info["alive"]:
                        try:
                            info["proc"].kill()
                            print(f"[supervisor] force-killed {info['id']}", flush=True)
                        except Exception:
                            pass

        threading.Thread(target=force_kill_after_grace, daemon=True).start()

    # ------------------------------------------------------------ state

    def public_state(self) -> dict[str, Any]:
        with self.lock:
            return {
                "worker_name": config.WORKER_NAME,
                "boot_id": self.boot_id,
                "current_id": self.current_id,
                "thumb_dir": str(self.thumb_dir),
                "probe_dir": str(self.probe_dir),
                "generations": self.public_state_locked()["generations"],
            }

    def public_state_locked(self) -> dict[str, Any]:
        generations = []
        for gid, info in self.generations.items():
            generations.append(
                {
                    "id": gid,
                    "seq": info["seq"],
                    "pid": info["pid"],
                    "alive": info["alive"],
                    "exit_code": info["exit_code"],
                    "started_at": info["started_at"],
                    "stopped_at": info["stopped_at"],
                    "stop_requested": info["stop_requested"],
                }
            )
        generations.sort(key=lambda g: g["seq"])
        return {"generations": generations}


# ------------------------------------------------------------ HTTP control API

def build_handler(supervisor: GenerationSupervisor) -> type[BaseHTTPRequestHandler]:
    class Handler(BaseHTTPRequestHandler):
        server_version = "ThumbSupervisor/1.0"

        def log_message(self, fmt: str, *args: Any) -> None:
            line = fmt % args
            # Polling endpoints are noisy; keep rotation/error lines visible.
            if '"GET /state' in line or '"GET /health' in line:
                return
            print(f"[supervisor-http] {self.address_string()} {line}", flush=True)

        def _send_json(self, status: int, body: dict[str, Any]) -> None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            self.send_response(status)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def do_GET(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            if path == "/health":
                self._send_json(200, {"ok": True})
            elif path == "/state":
                self._send_json(200, supervisor.public_state())
            elif path == "/probe/capabilities":
                self._send_json(200, supervisor.probe_capabilities())
            else:
                self._send_json(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            length = int(self.headers.get("Content-Length", 0) or 0)
            body: dict[str, Any] = {}
            if length:
                try:
                    raw = self.rfile.read(length)
                    body = json.loads(raw) if raw else {}
                except Exception:
                    body = {}
            if path == "/rotate":
                try:
                    result = supervisor.rotate()
                    self._send_json(200, result)
                except Exception as exc:
                    self._send_json(500, {"ok": False, "error": str(exc)})
            elif path == "/probe/write":
                try:
                    result = supervisor.write_probe(
                        str(body.get("token") or ""),
                        str(body.get("path") or ""),
                        str(body.get("content_b64") or ""),
                    )
                    self._send_json(200 if result.get("ok") else 400, result)
                except Exception as exc:
                    self._send_json(500, {"ok": False, "error": str(exc)})
            elif path == "/probe/reset":
                removed = supervisor.reset_probes(include_fresh=True)
                self._send_json(200, {"ok": True, "removed": removed})
            elif path == "/shutdown":
                supervisor.shutdown_all()
                self._send_json(200, {"ok": True})
            else:
                self._send_json(404, {"ok": False, "error": "not found"})

    return Handler


def main() -> int:
    supervisor = GenerationSupervisor()
    supervisor.boot_first()
    supervisor.reset_probes()
    cleaner_stop = threading.Event()
    threading.Thread(
        target=supervisor.probe_cleaner_loop,
        args=(cleaner_stop,),
        name="probe-cleaner",
        daemon=True,
    ).start()

    server = ThreadingHTTPServer(
        (config.SUPERVISOR_HOST, config.SUPERVISOR_PORT),
        build_handler(supervisor),
    )
    print(
        f"[supervisor] control API listening on "
        f"http://{config.SUPERVISOR_HOST}:{config.SUPERVISOR_PORT} "
        f"(rotate via POST /rotate, state via GET /state)",
        flush=True,
    )

    def handle_signal(signum: int, _frame: Any) -> None:
        print(f"[supervisor] signal {signum} received, shutting down generations", flush=True)
        threading.Thread(
            target=lambda: (supervisor.shutdown_all(), server.shutdown()),
            daemon=True,
        ).start()

    signal.signal(signal.SIGTERM, handle_signal)
    signal.signal(signal.SIGINT, handle_signal)

    try:
        server.serve_forever(poll_interval=0.5)
    finally:
        cleaner_stop.set()
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
