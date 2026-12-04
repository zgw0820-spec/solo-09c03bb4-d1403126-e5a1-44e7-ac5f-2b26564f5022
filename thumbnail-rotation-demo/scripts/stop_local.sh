#!/usr/bin/env bash
# 停止 scripts/run_local.sh 启动的本地整套进程。
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"

stop_pid() {
  local name="$1"
  local pidfile="$ROOT/data/$name.pid"
  [ -f "$pidfile" ] || return 0
  local pid
  pid="$(cat "$pidfile" 2>/dev/null || true)"
  if [ -n "${pid:-}" ] && kill -0 "$pid" 2>/dev/null; then
    echo "[stop_local] TERM $name pid=$pid"
    kill -TERM "$pid" 2>/dev/null || true
    for _ in $(seq 1 20); do
      kill -0 "$pid" 2>/dev/null || break
      sleep 0.5
    done
    if kill -0 "$pid" 2>/dev/null; then
      echo "[stop_local] KILL $name pid=$pid"
      kill -KILL "$pid" 2>/dev/null || true
    fi
  fi
  rm -f "$pidfile"
}

# 先停监管器：其 SIGTERM 处理器会通知所有 worker 代次优雅排空。
stop_pid supervisor
stop_pid collector

# 兜底：清理可能残留的本项目模块进程（模式刻意带 "python -m app." 前缀，
# 不会匹配到执行本脚本的 shell）。
for pat in "python -m app.supervisor" "python -m app.worker" "python -m app.collector"; do
  pids="$(pgrep -f "$pat" || true)"
  for p in $pids; do
    echo "[stop_local] cleanup leftover pid=$p ($pat)"
    kill -TERM "$p" 2>/dev/null || true
  done
done
sleep 1
for pat in "python -m app.supervisor" "python -m app.worker" "python -m app.collector"; do
  pids="$(pgrep -f "$pat" || true)"
  for p in $pids; do kill -KILL "$p" 2>/dev/null || true; done
done
echo "[stop_local] done"
