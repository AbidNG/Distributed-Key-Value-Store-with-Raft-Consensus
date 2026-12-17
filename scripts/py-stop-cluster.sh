#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
PID_DIR="$ROOT_DIR/data/pids"

if [[ ! -d "$PID_DIR" ]]; then
  echo "No running Python cluster PIDs found."
  exit 0
fi

for pid_file in "$PID_DIR"/py-*.pid; do
  [[ -e "$pid_file" ]] || continue
  node="$(basename "$pid_file" .pid)"
  pid="$(cat "$pid_file")"
  if kill -0 "$pid" 2>/dev/null; then
    kill "$pid" 2>/dev/null || true
    for _ in $(seq 1 30); do
      if ! kill -0 "$pid" 2>/dev/null; then
        break
      fi
      sleep 0.1
    done
    if kill -0 "$pid" 2>/dev/null; then
      kill -9 "$pid" 2>/dev/null || true
    fi
    echo "Stopped $node (PID $pid)"
  fi
  rm -f "$pid_file"
done
