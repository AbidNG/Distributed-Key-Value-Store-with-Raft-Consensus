#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

cleanup() {
  echo ""
  echo "==> Cleaning up demo cluster..."
  "$ROOT_DIR/scripts/stop-cluster.sh" >/dev/null 2>&1 || true
}
trap cleanup EXIT

rm -rf "$ROOT_DIR/data/node1" "$ROOT_DIR/data/node2" "$ROOT_DIR/data/node3" "$ROOT_DIR/data/pids" "$ROOT_DIR/data/logs"

echo "==> Step 1: Start 3-node RaftKV cluster"
"$ROOT_DIR/scripts/run-cluster.sh"

get_leader() {
  for port in 8081 8082 8083; do
    if out=$(curl -sf "http://127.0.0.1:$port/cluster/leader" 2>/dev/null); then
      python3 -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])' <<< "$out"
      return 0
    fi
  done
  return 1
}

port_for_node() {
  case "$1" in
    node1) echo 8081 ;;
    node2) echo 8082 ;;
    node3) echo 8083 ;;
  esac
}

raft_port_for_node() {
  case "$1" in
    node1) echo 9081 ;;
    node2) echo 9082 ;;
    node3) echo 9083 ;;
  esac
}

LEADER="$(get_leader)"
echo "==> Elected initial leader: $LEADER"

echo "==> Step 2: Store initial key-value pairs"
curl -sf -X PUT "http://127.0.0.1:8081/kv/user:1" -H "Content-Type: application/json" -d '{"value":"Abid"}' | python3 -m json.tool
curl -sf -X PUT "http://127.0.0.1:8082/kv/project" -H "Content-Type: application/json" -d '{"value":"RaftKV"}' | python3 -m json.tool
curl -sf -X PUT "http://127.0.0.1:8083/kv/status" -H "Content-Type: application/json" -d '{"value":"healthy"}' | python3 -m json.tool

echo "==> Step 3: Crash the leader ($LEADER) with SIGKILL"
LEADER_PID="$(cat "$ROOT_DIR/data/pids/$LEADER.pid")"
kill -9 "$LEADER_PID"
rm -f "$ROOT_DIR/data/pids/$LEADER.pid"
echo "Killed $LEADER (PID $LEADER_PID)"

echo "==> Step 4: Wait for automatic leader re-election"
NEW_LEADER=""
for _ in $(seq 1 30); do
  for port in 8081 8082 8083; do
    if [[ "$port" == "$(port_for_node "$LEADER")" ]]; then
      continue
    fi
    if out=$(curl -sf "http://127.0.0.1:$port/cluster/leader" 2>/dev/null); then
      cand=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])' <<< "$out")
      if [[ -n "$cand" && "$cand" != "$LEADER" ]]; then
        NEW_LEADER="$cand"
        break 2
      fi
    fi
  done
  sleep 0.25
done

if [[ -z "$NEW_LEADER" ]]; then
  echo "ERROR: No new leader elected!" >&2
  exit 1
fi
echo "==> New leader elected: $NEW_LEADER"

echo "==> Step 5: Continue writing to surviving majority"
NEW_PORT="$(port_for_node "$NEW_LEADER")"
curl -sf -X PUT "http://127.0.0.1:$NEW_PORT/kv/after_crash" -H "Content-Type: application/json" -d '{"value":"majority-survived"}' | python3 -m json.tool
curl -sf -X PUT "http://127.0.0.1:$NEW_PORT/kv/user:1" -H "Content-Type: application/json" -d '{"value":"Abid-Updated"}' | python3 -m json.tool

echo "==> Step 6: Restart failed node ($LEADER)"
PEERS="node1=127.0.0.1:9081|127.0.0.1:8081,node2=127.0.0.1:9082|127.0.0.1:8082,node3=127.0.0.1:9083|127.0.0.1:8083"
"$ROOT_DIR/bin/raftkv" \
  --id="$LEADER" \
  --http-addr="127.0.0.1:$(port_for_node "$LEADER")" \
  --raft-addr="127.0.0.1:$(raft_port_for_node "$LEADER")" \
  --peers="$PEERS" \
  --data-dir="$ROOT_DIR/data/$LEADER" \
  --log-level=info \
  >> "$ROOT_DIR/data/logs/$LEADER.log" 2>&1 &
echo $! > "$ROOT_DIR/data/pids/$LEADER.pid"
echo "Restarted $LEADER (PID $!)"

sleep 1.5

echo "==> Step 7: Verify all 3 nodes converged to identical committed state"
for port in 8081 8082 8083; do
  echo "--- Local KV snapshot from port $port ---"
  curl -sf "http://127.0.0.1:$port/kv?local=true" | python3 -m json.tool
done

echo "==> Demo completed successfully!"
