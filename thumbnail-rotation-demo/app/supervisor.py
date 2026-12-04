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

from . import config


class GenerationSupervisor:
    def __init__(self) -> None:
        self.lock = threading.RLock()
        self.generations: dict[str, dict[str, Any]] = {}
        self.current_id: str | None = None
        self.boot_id = uuid.uuid4().hex[:8]
        self.state_file = config.WORKER_STATE_DIR / "supervisor_state.json"
        config.WORKER_STATE_DIR.mkdir(parents=True, exist_ok=True)
        self.next_seq = self._load_seq()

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
            else:
                self._send_json(404, {"ok": False, "error": "not found"})

        def do_POST(self) -> None:  # noqa: N802
            path = self.path.split("?", 1)[0]
            length = int(self.headers.get("Content-Length", 0) or 0)
            if length:
                try:
                    self.rfile.read(length)
                except Exception:
                    pass
            if path == "/rotate":
                try:
                    body = supervisor.rotate()
                    self._send_json(200, body)
                except Exception as exc:
                    self._send_json(500, {"ok": False, "error": str(exc)})
            elif path == "/shutdown":
                supervisor.shutdown_all()
                self._send_json(200, {"ok": True})
            else:
                self._send_json(404, {"ok": False, "error": "not found"})

    return Handler


def main() -> int:
    supervisor = GenerationSupervisor()
    supervisor.boot_first()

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
        server.server_close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
