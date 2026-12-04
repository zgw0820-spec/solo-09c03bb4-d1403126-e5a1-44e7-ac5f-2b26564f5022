#!/usr/bin/env bash
# 以普通本地进程启动整套演练（不依赖 Docker）：
#   scripts/run_local.sh
# 然后打开 http://127.0.0.1:8000
# 停止：scripts/stop_local.sh
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"

if [ -x "$ROOT/.venv/bin/python" ]; then
  PY="$ROOT/.venv/bin/python"
else
  PY="python3"
  echo "[run_local] 未发现 .venv，使用系统 python3；如缺依赖请先运行: uv venv .venv && uv pip install -r requirements.txt" >&2
fi

mkdir -p "$ROOT/data/logs" "$ROOT/data/thumbnails" "$ROOT/data/worker-state"

# 快速演练可用环境变量调小延时，例如：DELAYED_WORK_SECONDS=3 scripts/run_local.sh
export DATA_DIR="$ROOT/data"
export THUMB_DIR="$ROOT/data/thumbnails"
export WORKER_STATE_DIR="$ROOT/data/worker-state"
export COLLECTOR_URL="http://127.0.0.1:8000"
export SUPERVISOR_URL="http://127.0.0.1:8081"
export SELF_URL="http://127.0.0.1:8000"
export PORT="8000"
export SUPERVISOR_PORT="8081"
export PYTHONUNBUFFERED="1"

# 直接后台启动并记录 PID；停止脚本先 TERM 监管器（它会优雅回收 worker 代次），
# 再 TERM 收集端，最后按模块名兜底清理。
nohup "$PY" -m app.collector > "$ROOT/data/logs/collector.log" 2>&1 &
echo $! > "$ROOT/data/collector.pid"

for i in $(seq 1 60); do
  if "$PY" -c "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8000/api/health', timeout=2)" 2>/dev/null; then
    break
  fi
  sleep 0.5
done

nohup "$PY" -m app.supervisor > "$ROOT/data/logs/supervisor.log" 2>&1 &
echo $! > "$ROOT/data/supervisor.pid"

sleep 2
echo "=============================================================="
echo " 演练页:      http://127.0.0.1:8000"
echo " Prometheus:  http://127.0.0.1:8000/metrics"
echo " 监管器状态:  http://127.0.0.1:8081/state"
echo " 日志:        $ROOT/data/logs/"
echo " 停止:        scripts/stop_local.sh"
echo " 自动校验:    .venv/bin/python scripts/e2e_check.py"
echo "=============================================================="
