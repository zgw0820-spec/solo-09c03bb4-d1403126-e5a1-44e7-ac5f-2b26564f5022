"""Worker generation process.

Each invocation is ONE generation of the same logical worker name
(``thumb-worker``). It pulls tasks from the collector, renders a real
thumbnail with Pillow into the shared thumbnail directory, and reports one
idempotent success event per task.

Lifecycle
---------
* On SIGTERM (rotation): stop claiming NEW tasks, finish tasks already in
  flight, flush reports, send a finalize with the generation's cumulative
  success count, then exit 0.
* Reports are retried indefinitely on transport errors / 5xx; the collector
  dedupes by deterministic event id, so retries and re-deliveries never
  double-count.
"""
from __future__ import annotations

import argparse
import hashlib
import itertools
import os
import queue
import random
import signal
import threading
import time
import traceback

from PIL import Image, ImageDraw, ImageFont

from . import config
from .httpio import HttpError, request_json

PALETTE = [
    (37, 99, 235),   # blue
    (16, 185, 129),  # emerald
    (245, 158, 11),  # amber
    (239, 68, 68),   # red
    (139, 92, 246),  # violet
    (14, 165, 233),  # sky
]


class WorkerGeneration:
    def __init__(self, generation: str):
        self.generation = generation
        self.worker_name = config.WORKER_NAME
        self.pid = os.getpid()

        self.draining = threading.Event()
        self.counter_lock = threading.Lock()
        self.completed = 0
        self.in_flight = 0

        self._seq = itertools.count(1)
        self.outbox: "queue.Queue[dict]" = queue.Queue()

    # ------------------------------------------------------------ logging / http

    def log(self, message: str) -> None:
        print(
            f"[{self.generation} pid={self.pid}] {time.strftime('%H:%M:%S')} {message}",
            flush=True,
        )

    def _post(self, path: str, payload: dict, timeout: float | None = None,
              retries: int = 0) -> tuple[int, dict]:
        return request_json(
            "POST",
            f"{config.COLLECTOR_URL}{path}",
            payload=payload,
            timeout=timeout or config.HTTP_TIMEOUT,
            retries=retries,
            retry_backoff=0.7,
        )

    def _post_best_effort(self, path: str, payload: dict) -> None:
        try:
            self._post(path, payload, retries=3)
        except Exception as exc:  # heartbeat/complete must never kill the worker
            self.log(f"POST {path} failed (ignored): {exc}")

    # ------------------------------------------------------------ lifecycle

    def register(self) -> void:
        payload = {
            "generation": self.generation,
            "worker_name": self.worker_name,
            "pid": self.pid,
            "started_at": time.time(),
        }
        for attempt in range(60):
            try:
                status, _ = self._post("/api/generations/register", payload)
                if status == 200:
                    self.log(f"registered as {self.worker_name} generation {self.generation}")
                    return
            except HttpError as exc:
                if attempt == 0:
                    self.log(f"collector not reachable yet ({exc}); retrying registration")
            time.sleep(1.0)
        self.log("WARNING: could not register with collector after 60s; continuing")

    def handle_signal(self, signum: int, _frame) -> None:  # noqa: ANN001
        self.log(f"received signal {signum} -> draining: stop claiming, finish in-flight work")
        self.draining.set()

    # ------------------------------------------------------------ threads

    def reporter_loop(self) -> None:
        """Drain the outbox; retry until the collector accepts the event."""
        backoff = 0.5
        while True:
            event = self.outbox.get()
            try:
                while True:
                    try:
                        status, body = self._post("/api/reports", event)
                    except HttpError as exc:
                        self.log(f"report {event['event_id']} transport error: {exc}; retry")
                        time.sleep(backoff)
                        backoff = min(backoff * 2, 10.0)
                        continue

                    if status == 200:
                        result = body.get("result")
                        extra = ""
                        if body.get("staged"):
                            extra = " [staged while paused]"
                        elif result == "duplicate":
                            extra = f" [duplicate hits={body.get('dup_hits')}]"
                        self.log(
                            f"report accepted {event['event_id']} -> {result}{extra}"
                        )
                        backoff = 0.5
                        break
                    if status >= 500:
                        self.log(f"report {event['event_id']} 5xx {status}; retry")
                        time.sleep(backoff)
                        backoff = min(backoff * 2, 10.0)
                        continue
                    # 4xx: a protocol/schema problem; retrying forever would
                    # block graceful drain. Log loudly and drop this event.
                    self.log(
                        f"report {event['event_id']} rejected HTTP {status}: {body}; "
                        "dropping event"
                    )
                    break
            finally:
                self.outbox.task_done()

    def heartbeat_loop(self) -> None:
        while not self.draining.is_set():
            with self.counter_lock:
                in_flight = self.in_flight
                completed = self.completed
            state = "draining" if self.draining.is_set() else "running"
            self._post_best_effort(
                "/api/generations/heartbeat",
                {
                    "generation": self.generation,
                    "worker_name": self.worker_name,
                    "pid": self.pid,
                    "state": state,
                    "in_flight": in_flight,
                    "completed": completed,
                },
            )
            self.draining.wait(config.HEARTBEAT_INTERVAL)

    def task_loop(self) -> None:
        while not self.draining.is_set():
            try:
                status, body = self._post(
                    "/api/tasks/claim",
                    {
                        "generation": self.generation,
                        "worker_name": self.worker_name,
                        "pid": self.pid,
                    },
                    retries=2,
                )
                task = body.get("task") if status == 200 else None
            except HttpError as exc:
                self.log(f"claim failed: {exc}")
                time.sleep(config.POLL_INTERVAL)
                continue

            if not task:
                time.sleep(config.POLL_INTERVAL)
                continue

            try:
                self.process_task(task)
            except Exception as exc:  # one bad task must not kill the generation
                self.log(f"task {task.get('id')} failed: {exc}\n{traceback.format_exc()}")
                self._post_best_effort(
                    "/api/tasks/fail",
                    {
                        "task_id": task["id"],
                        "generation": self.generation,
                        "error": f"{type(exc).__name__}: {exc}"[:800],
                    },
                )

    # ------------------------------------------------------------ thumbnail work

    def render_thumbnail(self, task: dict) -> tuple[Image.Image, str]:
        """Actually render a source image and downscale it to a thumbnail."""
        tid = task["id"]
        kind = task.get("kind", "normal")
        seed = int(hashlib.sha256(tid.encode("utf-8")).hexdigest()[:12], 16)
        rng = random.Random(seed)

        width, height = 800, 600
        c1 = rng.choice(PALETTE)
        c2 = tuple(min(255, channel + 45) for channel in c1)

        source = Image.new("RGB", (width, height), c1)
        draw = ImageDraw.Draw(source)
        for y in range(height):
            t = y / height
            color = tuple(int(c1[i] + (c2[i] - c1[i]) * t) for i in range(3))
            draw.line([(0, y), (width, y)], fill=color)

        for _ in range(14):
            x = rng.randint(40, width - 40)
            y = rng.randint(40, height - 140)
            radius = rng.randint(18, 80)
            color = rng.choice(PALETTE)
            if rng.random() < 0.5:
                draw.ellipse(
                    [x - radius, y - radius, x + radius, y + radius], fill=color
                )
            else:
                draw.rectangle(
                    [x - radius, y - radius, x + radius, y + radius], fill=color
                )

        draw.rectangle([36, height - 118, width - 36, height - 42], fill=(12, 12, 18))
        font = ImageFont.load_default()
        draw.text((58, height - 100), f"THUMB DRILL - {kind.upper()} TASK",
                  fill=(255, 255, 255), font=font)
        draw.text((58, height - 72),
                   f"task={tid} gen={self.generation} pid={self.pid}",
                   fill=(214, 214, 224), font=font)

        thumbnail = source.resize((192, 144), Image.LANCZOS)
        return source, thumbnail

    def process_task(self, task: dict) -> None:
        tid = task["id"]
        kind = task.get("kind", "normal")
        work_seconds = float(task.get("work_seconds") or config.NORMAL_WORK_SECONDS)

        with self.counter_lock:
            self.in_flight += 1
        try:
            config.THUMB_DIR.mkdir(parents=True, exist_ok=True)
            thumb_name = f"{tid}.jpg"
            thumb_path = config.THUMB_DIR / thumb_name

            self.log(
                f"claim task {tid} kind={kind} simulated_work={work_seconds:.1f}s "
                f"-> generating thumbnail"
            )
            _source, thumbnail = self.render_thumbnail(task)

            # Simulated processing latency. Delayed tasks make the old
            # generation visibly drain in-flight work during rotation.
            if work_seconds > 0:
                time.sleep(work_seconds)

            thumbnail.save(thumb_path, format="JPEG", quality=85, optimize=True)
            with Image.open(thumb_path) as check:
                check.verify()
            size = thumb_path.stat().st_size
            if size <= 0:
                raise RuntimeError(f"thumbnail file empty: {thumb_path}")

            thumb_url = f"/thumbnails/{thumb_name}"
            self._post_best_effort(
                "/api/tasks/complete",
                {
                    "task_id": tid,
                    "generation": self.generation,
                    "thumb_file": str(thumb_path),
                    "thumb_url": thumb_url,
                },
            )

            with self.counter_lock:
                self.completed += 1
                seq = next(self._seq)
                completed = self.completed

            event = {
                "event_id": f"{self.generation}:{tid}:success",
                "generation": self.generation,
                "worker_name": self.worker_name,
                "task_id": tid,
                "seq": seq,
                "kind": kind,
                "thumb_url": thumb_url,
                "ts": time.time(),
            }
            self.outbox.put(event)
            self.log(
                f"task {tid} done: {thumb_path.name} ({size} bytes); "
                f"generation cumulative success={completed}; event queued"
            )
        finally:
            with self.counter_lock:
                self.in_flight -= 1

    # ------------------------------------------------------------ main run

    def _wait_outbox_drained(self, timeout: float) -> None:
        """Wait until every queued event has been delivered.

        ``queue.Queue.join`` has no timeout parameter, so poll the internal
        unfinished-task counter (each ``put`` increments it and each
        ``task_done`` decrements it).
        """
        deadline = time.time() + timeout
        while self.outbox.unfinished_tasks > 0 and time.time() < deadline:
            time.sleep(0.1)
        if self.outbox.unfinished_tasks > 0:
            self.log(
                f"outbox still has {self.outbox.unfinished_tasks} undelivered event(s) "
                "after drain timeout; proceeding to finalize anyway"
            )

    def run(self) -> int:
        signal.signal(signal.SIGTERM, self.handle_signal)
        signal.signal(signal.SIGINT, self.handle_signal)

        self.register()

        reporter = threading.Thread(target=self.reporter_loop, name="reporter", daemon=True)
        heartbeat = threading.Thread(target=self.heartbeat_loop, name="heartbeat", daemon=True)
        reporters = [reporter, heartbeat]
        task_threads = [
            threading.Thread(target=self.task_loop, name=f"task-{i}", daemon=True)
            for i in range(max(1, config.WORKER_THREADS))
        ]
        for thread in reporters + task_threads:
            thread.start()

        self.log(
            f"generation online: name={self.worker_name} threads={config.WORKER_THREADS} "
            f"collector={config.COLLECTOR_URL} thumb_dir={config.THUMB_DIR}"
        )

        # Main thread waits for the graceful-shutdown signal.
        while not self.draining.wait(timeout=0.2):
            pass

        self.log("draining: waiting for in-flight tasks to finish ...")
        join_deadline = time.time() + config.DRAIN_TIMEOUT + config.DELAYED_WORK_SECONDS + 20
        for thread in task_threads:
            remaining = max(1.0, join_deadline - time.time())
            thread.join(timeout=remaining)

        self.log("in-flight tasks finished; waiting for report outbox to flush ...")
        self._wait_outbox_drained(config.DRAIN_TIMEOUT)

        with self.counter_lock:
            declared = self.completed
        try:
            status, _body = self._post(
                "/api/generations/finalize",
                {
                    "generation": self.generation,
                    "declared_success": declared,
                    "exit_code": 0,
                },
                retries=8,
                timeout=5.0,
            )
            self.log(f"finalize sent: declared_success={declared} status={status}")
        except HttpError as exc:
            self.log(f"finalize failed after retries: {exc}")

        self.log(f"generation {self.generation} exiting cleanly; total success={declared}")
        return 0


def main() -> int:
    parser = argparse.ArgumentParser(description="Thumbnail worker generation")
    parser.add_argument(
        "--generation",
        default=os.environ.get("GENERATION", "g1"),
        help="unique generation id (e.g. g1, g2)",
    )
    args = parser.parse_args()
    worker = WorkerGeneration(args.generation)
    try:
        return worker.run()
    except Exception:
        traceback.print_exc()
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
