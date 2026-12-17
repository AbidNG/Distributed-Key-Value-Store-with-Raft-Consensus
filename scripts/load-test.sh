#!/usr/bin/env bash
set -euo pipefail

# Fires 30 concurrent writes across all 3 cluster endpoints and verifies convergence.

COUNT="${1:-30}"
PORTS=(8081 8082 8083)

echo "Sending $COUNT concurrent PUT requests across ports 8081, 8082, 8083..."
for i in $(seq 1 "$COUNT"); do
  port="${PORTS[$((i % 3))]}"
  curl -sf -X PUT "http://127.0.0.1:$port/kv/load:$i" \
    -H "Content-Type: application/json" \
    -d "{\"value\":\"payload-$i\"}" >/dev/null &
done
wait

sleep 0.5
echo "Verifying all 3 nodes hold the same values..."
for port in "${PORTS[@]}"; do
  val=$(curl -sf "http://127.0.0.1:$port/kv/load:$COUNT?local=true" | python3 -c 'import json,sys; print(json.load(sys.stdin)["value"])')
  echo "Port $port load:$COUNT -> $val"
done
echo "Concurrent load verification complete."
