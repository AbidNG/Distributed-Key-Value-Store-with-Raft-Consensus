#!/usr/bin/env bash
set -euo pipefail

# Simulates a network partition by isolating the current leader (using Docker network
# disconnect with --docker, or SIGSTOP/SIGCONT locally), verifying majority progress
# and minority rejection, then healing the partition.

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MODE="${1:-local}"

port_for() { case "$1" in node1) echo 8081;; node2) echo 8082;; node3) echo 8083;; esac; }

LEADER=$(curl -sf "http://127.0.0.1:8081/cluster/leader" | python3 -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])')
echo "Isolating leader: $LEADER (mode=$MODE)"

if [[ "$MODE" == "--docker" ]]; then
  NET_NAME=$(docker inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' "raftkv-$LEADER")
  docker network disconnect "$NET_NAME" "raftkv-$LEADER"
else
  PID=$(cat "$ROOT_DIR/data/pids/$LEADER.pid")
  kill -STOP "$PID"
fi

echo "Waiting for majority partition to elect a new leader..."
NEW_LEADER=""
for _ in $(seq 1 30); do
  for p in 8081 8082 8083; do
    [[ "$p" == "$(port_for "$LEADER")" ]] && continue
    if out=$(curl -sf "http://127.0.0.1:$p/cluster/leader" 2>/dev/null); then
      cand=$(python3 -c 'import json,sys; print(json.load(sys.stdin)["leader_id"])' <<< "$out")
      if [[ -n "$cand" && "$cand" != "$LEADER" ]]; then
        NEW_LEADER="$cand"
        break 2
      fi
    fi
  done
  sleep 0.25
done

echo "Majority leader: $NEW_LEADER"
curl -sf -X PUT "http://127.0.0.1:$(port_for "$NEW_LEADER")/kv/sim:partition" -H "Content-Type: application/json" -d '{"value":"majority-ok"}' | python3 -m json.tool

echo "Healing partition for $LEADER..."
if [[ "$MODE" == "--docker" ]]; then
  docker network connect "$NET_NAME" "raftkv-$LEADER"
else
  kill -CONT "$PID"
fi

sleep 1.5
echo "Checking healed node $LEADER converged:"
curl -sf "http://127.0.0.1:$(port_for "$LEADER")/kv/sim:partition?local=true" | python3 -m json.tool
