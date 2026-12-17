# Distributed Key-Value Store with Raft Consensus (`RaftKV`)

A fault-tolerant, distributed key-value database implementing the **Raft consensus algorithm** from scratch with **gRPC** replication, ACID persistent storage, **linearizable `ReadIndex` reads**, log compaction snapshots, and an HTTP REST API with an embedded monitoring dashboard.

This repository contains **two complete, independent implementations** sharing the same [Protobuf/gRPC wire contract](proto/raft/v1/raft.proto) and REST API semantics:

| Implementation | Location / Branch | Stack | Storage Engine | Status |
|---|---|---|---|---|
| **Go (Reference)** | Root Go packages (`main`, `dev`, tag `v1.0.0`) | Go 1.26+, `net/http`, `grpc-go` | BoltDB (`bbolt`) | Released (`v1.0.0`) |
| **Python (Native Migration)** | [`python/`](python) (`python-migration` branch) | Python 3.12+, FastAPI, `asyncio`, `grpc.aio`, Pydantic v2 | SQLite (`WAL`, `synchronous=FULL`, `fullfsync=ON`) | Hardened (`43/43` tests) |

The Python implementation is completely standalone and does **not** invoke or depend on any Go binaries.

---

## Architecture Overview

```
                  +-----------------------------------+
                  |   HTTP Clients / Web Dashboard    |
                  +-----------------+-----------------+
                                    |
          +-------------------------+-------------------------+
          v                         v                         v
  +---------------+         +---------------+         +---------------+
  | Node 1 :8081  |<------->| Node 2 :8082  |<------->| Node 3 :8083  |
  | HTTP + Raft   |  gRPC   | HTTP + Raft   |  gRPC   | HTTP + Raft   |
  | gRPC :9081    |  :908x  | gRPC :9082    |  :908x  | gRPC :9083    |
  | Durable Store |         | Durable Store |         | Durable Store |
  +---------------+         +---------------+         +---------------+
```

- **Go architecture & consensus diagrams**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **Python architecture, storage & recovery design**: [docs/PYTHON_ARCHITECTURE.md](docs/PYTHON_ARCHITECTURE.md)
- **REST API specification**: [docs/API.md](docs/API.md)

---

## Project Structure

```
python/
├── pyproject.toml                   # Python packaging, pytest, ruff, strict mypy config
├── requirements.txt                 # Production & test dependencies
├── raftkv/
│   ├── main.py                      # Node CLI/env entrypoint (uvicorn + grpc.aio)
│   ├── bench.py                     # Async benchmark & resource driver
│   ├── proto/                       # Generated Python Protobuf & gRPC stubs
│   ├── raft/                        # Asyncio Raft consensus engine, types, RPCs
│   ├── storage/                     # Non-blocking SQLite WAL storage executor
│   ├── transport/                   # Pooled grpc.aio transport + partition hooks
│   └── kv/                          # StateMachine, FastAPI server, metrics, dashboard
└── tests/
    ├── test_storage.py              # SQLite WAL, fullfsync, non-blocking loop tests
    ├── test_raft.py                 # Raft consensus, safety, fault & chaos tests
    └── test_cluster.py              # 3-node gRPC + SQLite + FastAPI e2e tests

scripts/
├── py-run-cluster.sh                # Launch 3 independent Python nodes
├── py-stop-cluster.sh               # Gracefully stop Python cluster
├── py-demo.sh                       # End-to-end failover & persistence demo
├── py-benchmark.sh                  # Run Python benchmark driver
├── run-cluster.sh / demo.sh         # Go cluster & demo scripts
└── simulate-*.sh                    # Leader crash, follower crash, partition scripts

Dockerfile.python                    # Python 3.12-slim container image
docker-compose.python.yml            # 3-node Python cluster + Prometheus/Grafana profile
Dockerfile / docker-compose.yml      # Go container configuration
```

---

## Python Quick Start & Setup Guide

### 1. Prerequisites
- **Python 3.12+** (verified with `Python 3.12.16`)
- **`curl`**, **`lsof`** (used by cluster scripts)
- **Docker & Docker Compose** (optional, for containerized deployment)

### 2. Virtual Environment & Installation
```bash
git clone https://github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus.git
cd Distributed-Key-Value-Store-with-Raft-Consensus
git checkout python-migration

python3.12 -m venv python/.venv
python/.venv/bin/pip install --upgrade pip
python/.venv/bin/pip install -r python/requirements.txt
# Optional dev tools (lint + strict type-check):
python/.venv/bin/pip install ruff mypy
```

### 3. Running a Single Node (Standalone)
```bash
PYTHONPATH=python python/.venv/bin/python -m raftkv.main \
  --id=node1 \
  --http-addr=127.0.0.1:8081 \
  --raft-addr=127.0.0.1:9081 \
  --data-dir=data/single-node1
```

### 4. Running a Three-Node Python Cluster
```bash
./scripts/py-run-cluster.sh
```
This launches 3 independent Python processes:
- **node1**: HTTP `http://127.0.0.1:8081`, gRPC `127.0.0.1:9081`, DB `data/py-node1/raftkv.db`
- **node2**: HTTP `http://127.0.0.1:8082`, gRPC `127.0.0.1:9082`, DB `data/py-node2/raftkv.db`
- **node3**: HTTP `http://127.0.0.1:8083`, gRPC `127.0.0.1:9083`, DB `data/py-node3/raftkv.db`

*(If ports `8081..8083` / `9081..9083` are already occupied, override them via `PY_HTTP_PORT_1..3` and `PY_RAFT_PORT_1..3`.)*

Stop the cluster cleanly:
```bash
./scripts/py-stop-cluster.sh
```

---

## API Reference & Monitoring

Full REST documentation is in [docs/API.md](docs/API.md). Quick examples:

```bash
# Write (followers automatically forward to leader)
curl -X PUT http://127.0.0.1:8082/kv/user:1 \
  -H "Content-Type: application/json" \
  -d '{"value": "Abid"}'

# Linearizable ReadIndex read
curl http://127.0.0.1:8083/kv/user:1

# Delete & List
curl -X DELETE http://127.0.0.1:8081/kv/user:1
curl http://127.0.0.1:8081/kv

# Health, Readiness, Cluster Introspection & Metrics
curl http://127.0.0.1:8081/health
curl http://127.0.0.1:8081/ready
curl http://127.0.0.1:8081/cluster/status
curl http://127.0.0.1:8081/cluster/leader
curl http://127.0.0.1:8081/cluster/nodes
curl http://127.0.0.1:8081/metrics
```

- **Web Dashboard**: Open `http://127.0.0.1:8081/dashboard` to view leader status, term, cluster health, replication `next_index`/`match_index`, and test KV operations interactively.
- **Prometheus & Grafana**: Start with `--profile monitoring` in Docker Compose to expose Prometheus (`:9090`) and Grafana (`:3000`).
- **Configuration Options (Phase 5 Hardening)**:
  - `MAX_GRPC_MSG_BYTES` / `--max-grpc-msg-bytes`: Configurable gRPC max send/receive frame size applied symmetrically to channels and server (default `67108864` / `64 MiB`; snapshots exceeding `max - 64 KiB` are explicitly rejected).
  - `CORS_ORIGINS` / `--cors-origins`: Comma-separated HTTP CORS allow-list (disabled by default; wildcard CORS is not enabled).
  - `GET /kv?limit=<n>&offset=<k>`: SQL-backed `LIMIT`/`OFFSET` pagination over sorted keys (`0 <= limit <= 10000`, `offset >= 0`; returns `400` on invalid bounds).
- **Security Notice**: HTTP REST and inter-node gRPC run unauthenticated over plaintext for local/isolated lab environments. Do **not** expose cluster HTTP or gRPC ports directly to untrusted networks without TLS/mTLS and authentication.

---

## Reproducible Demo & Benchmarks

### Automated Failover & Persistence Demo
```bash
./scripts/py-demo.sh
```
Demonstrates cluster boot, leader election, follower write forwarding, replication across all 3 SQLite stores, `SIGKILL` leader crash, automatic re-election, writes during outage, crashed-node catch-up, and full-cluster restart persistence.

### Benchmark Driver
With a Python cluster running (`./scripts/py-run-cluster.sh`):
```bash
# 15s run, 8 concurrent workers, 70% writes / 30% reads
./scripts/py-benchmark.sh 15 8 70

# Or invoke the driver directly with custom targets/intervals:
PYTHONPATH=python python/.venv/bin/python -m raftkv.bench \
  --duration=60 --interval=20 --concurrency=8 --write-pct=70 --pid-prefix=py-
```

---

## Docker Deployment (Python)

```bash
# Build and start 3-node Python cluster with persistent volumes
docker compose -f docker-compose.python.yml up -d --build

# Optional: include Prometheus (:9090) and Grafana (:3000)
docker compose -f docker-compose.python.yml --profile monitoring up -d --build

# Verify readiness and failover
docker compose -f docker-compose.python.yml ps
curl -sf http://localhost:8081/ready
curl -sf http://localhost:8081/cluster/status

# Tear down containers and volumes
docker compose -f docker-compose.python.yml down -v
```

**Observed Docker Validation**: Re-validated Phase 5 final build of [Dockerfile.python](Dockerfile.python) + [docker-compose.python.yml](docker-compose.python.yml) live on Docker Desktop `29.10.2` / Docker Compose `v5.8.1` (isolated project `raftkv-py-val`, ports `8181..8183`): all 3 containers passed `/ready`, elected `node3` (`term 1`), forwarded writes and SQLite-paginated queries (`?limit=1&offset=1`, `?limit=-1 -> 400`), converged local reads across all 3 nodes, failed over to `node1` (`term 2`) on `docker kill raftkv-py-node3`, committed writes during outage, converged `node3` after `docker start raftkv-py-node3`, and preserved committed KV state across a full-cluster `stop` + `start`.

---

## Testing & Code Quality (Python)

```bash
cd python
./.venv/bin/pytest -v
./.venv/bin/ruff check .
./.venv/bin/mypy raftkv tests
```

- **`pytest -v`**: **43/43 passed** (`test_storage.py`: 6, `test_raft.py`: 20, `test_cluster.py`: 17) covering Raft elections, vote rejections, log fast rollback, Figure 2 Rule 5 safety, §5.4.2 current-term commits, §6.4 `ReadIndex` partition rejection, delayed/dropped RPC chaos, storage I/O failures, transient apply retries & permanent fail-stop `/ready=503` + leader write rejection before `propose()`, SQLite `LIMIT`/`OFFSET` pagination & bounds checks, deterministic per-peer replication/snapshot serialization, propose cancellation durability, >4 MiB gRPC snapshot transfer & oversized rejection, CORS/dashboard XSS hardening, asymmetric partitions, async task/channel leak checks, interrupted snapshot recovery, concurrent leader failovers, and non-blocking event-loop verification.
- **`ruff check .`**: Passed (`0` errors).
- **`mypy raftkv tests` (strict mode)**: Passed (`Success: no issues found in 24 source files`).

---

## Side-by-Side Benchmark Comparison (Go vs. Python)

### Test Environment (Identical for Both)
- **Hardware**: Apple M1, `8` CPU cores, `8 GB` RAM
- **OS**: macOS `27.2.1` (`Darwin 27.2.0 arm64`)
- **Runtimes**: Go `go1.27.5` vs. Python `3.12.16`
- **Cluster Configuration**: 3 local OS processes (`127.0.0.1:18081..18083` HTTP, `127.0.0.1:19081..19083` gRPC), `SNAPSHOT_THRESHOLD=500`, `key_space=200`
- **Durability**: Full hardware flush enabled on both engines (Go BoltDB `NoSync=false` using `F_FULLFSYNC`; Python SQLite `journal_mode=WAL`, `synchronous=FULL`, `fullfsync=ON` using `F_FULLFSYNC`)
- **Driver**: `python -m raftkv.bench` (with cross-check via `go run ./cmd/raftkv-bench`)

### Workload Matrix (`15s` runs unless noted)

| Scenario | Implementation | Throughput | Avg | P50 | P95 | P99 | Max | Errors | CPU / Node | RSS / Node |
|---|---|---|---|---|---|---|---|---|---|---|
| `c=4`, `70%` write / `30%` read | **Go** | `39.04 ops/s` | `102.14ms` | `107.51ms` | `167.66ms` | `184.15ms` | `228.35ms` | `0.00%` | `4.7–6.5%` | `22.8–23.2 MB` |
| `c=4`, `70%` write / `30%` read | **Python** | `66.23 ops/s` | `60.34ms` | `60.18ms` | `92.65ms` | `103.52ms` | `114.71ms` | `0.00%` | `13.7–14.9%` | `41.8–45.6 MB` |
| `c=8`, `70%` write / `30%` read | **Go** | `40.36 ops/s` | `197.05ms` | `201.54ms` | `302.08ms` | `347.95ms` | `395.48ms` | `0.00%` | `4.2–5.9%` | `22.3–23.2 MB` |
| `c=8`, `70%` write / `30%` read | **Python** | `64.62 ops/s` | `123.42ms` | `121.54ms` | `180.01ms` | `199.51ms` | `245.79ms` | `0.00%` | `13.4–15.7%` | `42.8–46.2 MB` |
| `c=16`, `70%` write / `30%` read | **Go** | `43.04 ops/s` | `369.53ms` | `366.94ms` | `553.44ms` | `615.54ms` | `727.81ms` | `0.15%` | `5.4–7.5%` | `22.7–23.6 MB` |
| `c=16`, `70%` write / `30%` read | **Python** | `67.67 ops/s` | `235.41ms` | `233.27ms` | `360.04ms` | `467.24ms` | `597.07ms` | `0.00%` | `12.5–13.6%` | `42.9–60.7 MB` |
| `c=8`, `100%` writes | **Go** | `28.84 ops/s` | `275.78ms` | `275.54ms` | `349.02ms` | `376.06ms` | `404.85ms` | `0.00%` | `4.4–7.1%` | `22.9–23.8 MB` |
| `c=8`, `100%` writes | **Python** | `38.57 ops/s` | `206.90ms` | `211.17ms` | `229.48ms` | `243.93ms` | `254.34ms` | `0.00%` | `10.6–13.7%` | `41.8–45.5 MB` |
| `c=8`, `100%` linearizable reads | **Go** | `1,502.26 ops/s` | `5.32ms` | `5.10ms` | `6.88ms` | `8.50ms` | `23.54ms` | `0.00%` | `16.7–29.1%` | `23.7–24.9 MB` |
| `c=8`, `100%` linearizable reads | **Python** | `975.21 ops/s` | `8.20ms` | `8.13ms` | `9.96ms` | `13.53ms` | `31.81ms` | `0.00%` | `64.9–65.5%` | `51.3–61.0 MB` |
| `c=8`, `70/30` **60s sustained** | **Go** | `41.23 ops/s` | `193.95ms` | `197.17ms` | `297.04ms` | `342.46ms` | `426.68ms` | `0.00%` | `4.7–8.2%` | `24.1–24.6 MB` |
| `c=8`, `70/30` **60s sustained** | **Python** | `65.13 ops/s` | `122.71ms` | `124.13ms` | `184.92ms` | `209.42ms` | `467.95ms` | `0.00%` | `13.4–16.2%` | `45.6–55.7 MB` |

*(Go `cmd/raftkv-bench` cross-check at `c=8, 70/30, 15s`: **Go** `39.62 ops/sec` (`201.1ms` avg, `0` errors); **Python** `64.51 ops/sec` (`123.8ms` avg, `0` errors). Earlier Go 30-minute sustained soak on the same host: `38.81 ops/sec`, `69,860` ops, `0` errors, `98` compactions; Go burst `100%` read with Go multi-threaded client: `15,881.51 ops/sec`.)*

### Fault Recovery Under Active Workload

| Metric | Go | Python |
|---|---|---|
| Leader `SIGKILL` -> new leader elected | `785.7ms` | `521.0ms` |
| Leader `SIGKILL` -> writes succeeding again | `856.8ms` | `553.2ms` |
| Follower `SIGKILL` + 25 writes -> catch-up after restart | `4,146.3ms` | `617.6ms` |

*(Note: Election recovery times vary across runs due to randomized `300ms–600ms` election timeouts; follower catch-up latency reflects startup + `AppendEntries` round-trip plus BoltDB vs. SQLite WAL disk flush timing.)*

### Engineering Analysis
- **Go Advantages**: Go uses **~2x–2.5x less RAM** (`22–25 MB` vs. `42–65 MB` RSS), **~2x–3x lower CPU**, and delivers **1.54x higher linearizable read throughput** in `bench.py` (`1,502` vs. `975` ops/sec) with lower read CPU (`16–29%` vs. `65%`).
- **Write Path Difference**: On macOS APFS with `F_FULLFSYNC` enabled on both engines, SQLite's sequential WAL append commits faster per transaction than BoltDB's copy-on-write B+tree page shadow + freelist sync, yielding higher single-write commit throughput (`38.57` vs. `28.84` ops/sec on 100% writes) while keeping `~4.0 MB` WAL + DB footprint vs. BoltDB's `0.5 MB`.
