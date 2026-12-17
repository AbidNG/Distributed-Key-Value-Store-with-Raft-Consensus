#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

VENV_PY="$ROOT_DIR/python/.venv/bin/python"
if [[ ! -x "$VENV_PY" ]]; then
  echo "Python virtualenv not found at $ROOT_DIR/python/.venv" >&2
  exit 1
fi
export PYTHONPATH="$ROOT_DIR/python"

H1="${PY_HTTP_PORT_1:-8081}"
H2="${PY_HTTP_PORT_2:-8082}"
H3="${PY_HTTP_PORT_3:-8083}"
R1="${PY_RAFT_PORT_1:-9081}"
R2="${PY_RAFT_PORT_2:-9082}"
R3="${PY_RAFT_PORT_3:-9083}"

cleanup() {
  echo ""
  echo "==> Cleaning up Python demo cluster..."
  "$ROOT_DIR/scripts/py-stop-cluster.sh" >/dev/null 2>&1 || true
}
trap cleanup EXIT

rm -rf "$ROOT_DIR/data/py-node1" "$ROOT_DIR/data/py-node2" "$ROOT_DIR/data/py-node3" \
       "$ROOT_DIR/data/pids"/py-*.pid "$ROOT_DIR/data/logs"/py-*.log

echo "==> Step 1: Start 3 independent Python RaftKV nodes"
"$ROOT_DIR/scripts/py-run-cluster.sh"

get_leader() {
  for port in "$H1" "$H2" "$H3"; do
    if out=$(curl -sf "http://127.0.0.1:$port/cluster/leader" 2>/dev/null); then
      "$VENV_PY" -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])' <<< "$out"
      return 0
    fi
  done
  return 1
}

port_for_node() {
  case "$1" in node1) echo "$H1";; node2) echo "$H2";; node3) echo "$H3";; esac
}
rport_for_node() {
  case "$1" in node1) echo "$R1";; node2) echo "$R2";; node3) echo "$R3";; esac
}

LEADER="$(get_leader)"
FOLLOWER="node2"
[[ "$LEADER" == "node2" ]] && FOLLOWER="node3"
echo "==> Elected initial leader: $LEADER (sending writes via follower $FOLLOWER)"

echo "==> Step 2: Demonstrate follower write forwarding & replication"
curl -sf -i -X PUT "http://127.0.0.1:$(port_for_node "$FOLLOWER")/kv/user:1" \
  -H "Content-Type: application/json" -d '{"value":"Abid"}' | sed -n '1,12p'
curl -sf -X PUT "http://127.0.0.1:$(port_for_node "$FOLLOWER")/kv/runtime" \
  -H "Content-Type: application/json" -d '{"value":"Python-3.12-asyncio"}' | "$VENV_PY" -m json.tool

sleep 0.3
echo "==> Verifying local SQLite state replicated to all 3 nodes:"
for port in "$H1" "$H2" "$H3"; do
  echo "  Port $port: $(curl -sf "http://127.0.0.1:$port/kv?local=true")"
done

echo "==> Step 3: Crash current leader ($LEADER) with SIGKILL"
LEADER_PID="$(cat "$ROOT_DIR/data/pids/py-$LEADER.pid")"
kill -9 "$LEADER_PID"
rm -f "$ROOT_DIR/data/pids/py-$LEADER.pid"
echo "Killed $LEADER (PID $LEADER_PID)"

echo "==> Step 4: Wait for automatic new leader election"
NEW_LEADER=""
for _ in $(seq 1 40); do
  for port in "$H1" "$H2" "$H3"; do
    [[ "$port" == "$(port_for_node "$LEADER")" ]] && continue
    if out=$(curl -sf "http://127.0.0.1:$port/cluster/leader" 2>/dev/null); then
      cand=$("$VENV_PY" -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])' <<< "$out")
      if [[ -n "$cand" && "$cand" != "$LEADER" ]]; then
        NEW_LEADER="$cand"
        break 2
      fi
    fi
  done
  sleep 0.2
done

if [[ -z "$NEW_LEADER" ]]; then
  echo "ERROR: No new leader elected!" >&2
  exit 1
fi
echo "==> New leader elected: $NEW_LEADER"

echo "==> Step 5: Write new data to surviving majority"
NEW_PORT="$(port_for_node "$NEW_LEADER")"
curl -sf -X PUT "http://127.0.0.1:$NEW_PORT/kv/after_crash" \
  -H "Content-Type: application/json" -d '{"value":"majority-survived"}' | "$VENV_PY" -m json.tool
curl -sf -X PUT "http://127.0.0.1:$NEW_PORT/kv/user:1" \
  -H "Content-Type: application/json" -d '{"value":"Abid-Updated"}' | "$VENV_PY" -m json.tool

echo "==> Step 6: Restart failed node ($LEADER) and verify catch-up convergence"
PEERS="node1=127.0.0.1:$R1|127.0.0.1:$H1,node2=127.0.0.1:$R2|127.0.0.1:$H2,node3=127.0.0.1:$R3|127.0.0.1:$H3"
"$VENV_PY" -m raftkv.main \
  --id="$LEADER" \
  --http-addr="127.0.0.1:$(port_for_node "$LEADER")" \
  --raft-addr="127.0.0.1:$(rport_for_node "$LEADER")" \
  --peers="$PEERS" \
  --data-dir="$ROOT_DIR/data/py-$LEADER" \
  --log-level=info \
  >> "$ROOT_DIR/data/logs/py-$LEADER.log" 2>&1 &
echo $! > "$ROOT_DIR/data/pids/py-$LEADER.pid"
sleep 1.5

for port in "$H1" "$H2" "$H3"; do
  echo "  Port $port converged: $(curl -sf "http://127.0.0.1:$port/kv?local=true")"
done

echo "==> Step 7: Full cluster restart -> verify SQLite WAL persistence"
"$ROOT_DIR/scripts/py-stop-cluster.sh"
"$ROOT_DIR/scripts/py-run-cluster.sh"
sleep 0.5
echo "  Persisted data after full restart: $(curl -sf "http://127.0.0.1:$H1/kv")"

echo "==> Python RaftKV demo completed successfully!"
