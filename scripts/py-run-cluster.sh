#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

VENV_PY="$ROOT_DIR/python/.venv/bin/python"
if [[ ! -x "$VENV_PY" ]]; then
  echo "Python virtualenv not found at $ROOT_DIR/python/.venv" >&2
  echo "Create it with: python3.12 -m venv python/.venv && python/.venv/bin/pip install -r python/requirements.txt" >&2
  exit 1
fi

export PYTHONPATH="$ROOT_DIR/python"
mkdir -p "$ROOT_DIR/data/logs" "$ROOT_DIR/data/pids"

H1="${PY_HTTP_PORT_1:-8081}"
H2="${PY_HTTP_PORT_2:-8082}"
H3="${PY_HTTP_PORT_3:-8083}"
R1="${PY_RAFT_PORT_1:-9081}"
R2="${PY_RAFT_PORT_2:-9082}"
R3="${PY_RAFT_PORT_3:-9083}"

PEERS="node1=127.0.0.1:$R1|127.0.0.1:$H1,node2=127.0.0.1:$R2|127.0.0.1:$H2,node3=127.0.0.1:$R3|127.0.0.1:$H3"

check_port_free() {
  local port="$1"
  if lsof -nP -iTCP:"$port" -sTCP:LISTEN >/dev/null 2>&1; then
    echo "ERROR: Port $port is already in use. Stop existing process or override PY_HTTP_PORT_*/PY_RAFT_PORT_*." >&2
    exit 1
  fi
}

start_node() {
  local id="$1"
  local http_port="$2"
  local raft_port="$3"
  local pid_file="$ROOT_DIR/data/pids/py-$id.pid"

  if [[ -f "$pid_file" ]] && kill -0 "$(cat "$pid_file")" 2>/dev/null; then
    echo "Python $id already running (PID $(cat "$pid_file"))"
    return
  fi

  check_port_free "$http_port"
  check_port_free "$raft_port"

  "$VENV_PY" -m raftkv.main \
    --id="$id" \
    --http-addr="127.0.0.1:$http_port" \
    --raft-addr="127.0.0.1:$raft_port" \
    --peers="$PEERS" \
    --data-dir="$ROOT_DIR/data/py-$id" \
    --log-level=info \
    > "$ROOT_DIR/data/logs/py-$id.log" 2>&1 &

  local pid=$!
  echo "$pid" > "$pid_file"
  sleep 0.2
  if ! kill -0 "$pid" 2>/dev/null; then
    echo "ERROR: Python $id exited immediately. Log:" >&2
    cat "$ROOT_DIR/data/logs/py-$id.log" >&2 || true
    exit 1
  fi
  echo "Started Python $id (PID $pid, HTTP :$http_port, gRPC :$raft_port)"
}

start_node node1 "$H1" "$R1"
start_node node2 "$H2" "$R2"
start_node node3 "$H3" "$R3"

echo "Waiting for Python Raft leader election..."
for _ in $(seq 1 40); do
  for port in "$H1" "$H2" "$H3"; do
    if resp=$(curl -sf "http://127.0.0.1:$port/cluster/leader" 2>/dev/null); then
      echo "Python cluster ready! Leader info: $resp"
      echo "Dashboard: http://127.0.0.1:$H1/dashboard"
      exit 0
    fi
  done
  sleep 0.25
done

echo "Timed out waiting for Python leader election. Check data/logs/py-*.log" >&2
exit 1
