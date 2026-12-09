#!/usr/bin/env bash
# Docker-less stand-in for the compose lifecycle, so the demos can be tried
# on a bare machine:  examples/local_server.sh start|stop|restart|status
#
# start  — launches uvicorn under a supervise loop (mimics
#          `restart: unless-stopped`) on 127.0.0.1:8080, WAL at data/allocator.wal
# stop   — stops supervisor and server and waits for the port to be released
#          (stays down, like `docker compose stop`)
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PY="$ROOT/.venv/bin/python"
[ -x "$PY" ] || PY="$(command -v python3)"
DATA="$ROOT/data"
SUP_PID="$DATA/supervisor.pid"
PORT="${PORT:-8080}"
mkdir -p "$DATA"

export WAL_PATH="$DATA/allocator.wal"
export ENABLE_CRASH_INJECTION=1
export FSYNC_DELAY_MS=0
# 与 docker-compose.yml 的上限保持一致；可用 MAX_PENDING_CLAIMS=N 覆盖。
export MAX_PENDING_CLAIMS="${MAX_PENDING_CLAIMS:-4}"

is_running() { [ -f "$SUP_PID" ] && kill -0 "$(cat "$SUP_PID")" 2>/dev/null; }

uvicorn_pids() { pgrep -f "uvicorn app.main:app" 2>/dev/null || true; }

wait_health() {
  for _ in $(seq 1 60); do
    if "$PY" -c "import urllib.request,sys; urllib.request.urlopen('http://127.0.0.1:${PORT}/healthz', timeout=1)" >/dev/null 2>&1; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}

case "${1:-}" in
  start)
    if is_running; then echo "already running (supervisor pid $(cat "$SUP_PID"))"; exit 0; fi
    cd "$ROOT"
    nohup "$ROOT/examples/_supervise.sh" "$PY" -m uvicorn app.main:app \
      --host 127.0.0.1 --port "$PORT" >>"$DATA/server.log" 2>&1 &
    echo $! >"$SUP_PID"
    echo "started (supervisor pid $(cat "$SUP_PID")); log: $DATA/server.log"
    if wait_health; then echo "healthy on http://127.0.0.1:${PORT}"; else
      echo "warning: health check did not pass within 30s; see $DATA/server.log" >&2
    fi
    ;;
  stop)
    if is_running; then kill "$(cat "$SUP_PID")" 2>/dev/null || true; fi
    # The supervisor's argv also contains the uvicorn command line, so pkill
    # by pattern covers both the restart loop and the server worker.
    pkill -f "uvicorn app.main:app" 2>/dev/null || true
    # Wait for graceful shutdown / port release instead of racing a restart.
    for _ in $(seq 1 50); do
      [ -z "$(uvicorn_pids)" ] && break
      sleep 0.2
    done
    pkill -9 -f "uvicorn app.main:app" 2>/dev/null || true
    rm -f "$SUP_PID"
    echo "stopped"
    ;;
  restart)
    "$0" stop
    sleep 1
    "$0" start
    ;;
  status)
    if is_running; then echo "running (supervisor pid $(cat "$SUP_PID"))"; else echo "not running"; fi
    ;;
  *)
    echo "usage: $0 start|stop|restart|status" >&2
    exit 2
    ;;
esac
