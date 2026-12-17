#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

BIN="$ROOT_DIR/bin/raftkv"
if [[ ! -x "$BIN" ]]; then
  echo "Building raftkv binary..."
  go build -o "$BIN" ./cmd/raftkv
fi

mkdir -p "$ROOT_DIR/data/logs" "$ROOT_DIR/data/pids"

PEERS="node1=127.0.0.1:9081|127.0.0.1:8081,node2=127.0.0.1:9082|127.0.0.1:8082,node3=127.0.0.1:9083|127.0.0.1:8083"

start_node() {
  local id="$1"
  local http_port="$2"
  local raft_port="$3"
  local pid_file="$ROOT_DIR/data/pids/$id.pid"

  if [[ -f "$pid_file" ]] && kill -0 "$(cat "$pid_file")" 2>/dev/null; then
    echo "$id already running (PID $(cat "$pid_file"))"
    return
  fi

  "$BIN" \
    --id="$id" \
    --http-addr="127.0.0.1:$http_port" \
    --raft-addr="127.0.0.1:$raft_port" \
    --peers="$PEERS" \
    --data-dir="$ROOT_DIR/data/$id" \
    --log-level=info \
    > "$ROOT_DIR/data/logs/$id.log" 2>&1 &

  echo $! > "$pid_file"
  echo "Started $id (PID $!, HTTP :$http_port, Raft :$raft_port)"
}

start_node node1 8081 9081
start_node node2 8082 9082
start_node node3 8083 9083

echo "Waiting for Raft leader election..."
for _ in $(seq 1 30); do
  for port in 8081 8082 8083; do
    if resp=$(curl -sf "http://127.0.0.1:$port/cluster/leader" 2>/dev/null); then
      echo "Cluster ready! Leader info: $resp"
      echo "Dashboard: http://127.0.0.1:8081/dashboard"
      exit 0
    fi
  done
  sleep 0.25
done

echo "Timed out waiting for leader election. Check data/logs/*.log" >&2
exit 1
