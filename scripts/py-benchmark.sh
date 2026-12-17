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

DURATION="${1:-15}"
CONCURRENCY="${2:-8}"
WRITE_PCT="${3:-70}"
H1="${PY_HTTP_PORT_1:-8081}"
H2="${PY_HTTP_PORT_2:-8082}"
H3="${PY_HTTP_PORT_3:-8083}"

"$VENV_PY" -m raftkv.bench \
  --targets="http://127.0.0.1:$H1,http://127.0.0.1:$H2,http://127.0.0.1:$H3" \
  --duration="$DURATION" \
  --concurrency="$CONCURRENCY" \
  --write-pct="$WRITE_PCT" \
  --data-dir="$ROOT_DIR/data" \
  --pid-prefix="py-"
