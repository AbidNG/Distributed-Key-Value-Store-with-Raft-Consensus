# Distributed Key-Value Store with Raft Consensus (`RaftKV`)

A fault-tolerant, distributed key-value database implemented from scratch in **Python 3.12+** using the **Raft consensus algorithm**, **gRPC (`grpc.aio`)** replication, **SQLite WAL** ACID persistence, **linearizable `ReadIndex` reads**, log compaction snapshots, and a **FastAPI** HTTP REST API with an embedded monitoring dashboard.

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
  | SQLite WAL    |         | SQLite WAL    |         | SQLite WAL    |
  +---------------+         +---------------+         +---------------+
```

- **Architecture, Raft consensus & storage design**: [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)
- **REST API specification**: [docs/API.md](docs/API.md)

---

## Project Structure

```
.
├── Dockerfile                       # Python 3.12-slim container image
├── docker-compose.yml               # 3-node cluster + Prometheus/Grafana profile
├── Makefile                         # Test, lint, typecheck, demo, and Docker helpers
├── pyproject.toml                   # Python packaging, pytest, ruff, strict mypy config
├── requirements.txt                 # Production & test dependencies
├── proto/raft/v1/raft.proto         # gRPC & Protobuf service definition
├── raftkv/
│   ├── main.py                      # Node CLI/env entrypoint (uvicorn + grpc.aio)
│   ├── bench.py                     # Async benchmark & resource driver
│   ├── proto/                       # Generated Python Protobuf & gRPC stubs
│   ├── raft/                        # Asyncio Raft consensus engine, types, RPCs
│   ├── storage/                     # Non-blocking SQLite WAL storage executor
│   ├── transport/                   # Pooled grpc.aio transport + partition hooks
│   └── kv/                          # StateMachine, FastAPI server, metrics, dashboard
├── tests/
│   ├── test_storage.py              # SQLite WAL, fullfsync, pagination, loop tests
│   ├── test_raft.py                 # Raft consensus, safety, fault & chaos tests
│   └── test_cluster.py              # 3-node gRPC + SQLite + FastAPI e2e tests
├── scripts/
│   ├── run-cluster.sh               # Launch 3 independent local nodes
│   ├── stop-cluster.sh              # Gracefully stop local cluster
│   ├── demo.sh                      # End-to-end failover & persistence demo
│   ├── benchmark.sh                 # Run async load & latency benchmark
│   ├── load-test.sh                 # Concurrent REST load verification
│   ├── simulate-leader-crash.sh     # Kill leader and verify failover + catch-up
│   ├── simulate-follower-crash.sh   # Kill follower and verify catch-up
│   └── simulate-partition.sh        # Network partition simulation (local or Docker)
└── monitoring/                      # Prometheus & Grafana provisioning configs
```

---

## Quick Start & Setup Guide

### 1. Prerequisites
- **Python 3.12+** (verified with `Python 3.12.16`)
- **`curl`**, **`lsof`** (used by cluster helper scripts)
- **Docker & Docker Compose** (optional, for containerized deployment)

### 2. Virtual Environment & Installation
```bash
git clone https://github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus.git
cd Distributed-Key-Value-Store-with-Raft-Consensus

python3.12 -m venv .venv
./.venv/bin/pip install --upgrade pip
./.venv/bin/pip install -r requirements.txt ruff mypy
```

### 3. Run a Three-Node Local Cluster
```bash
./scripts/run-cluster.sh
```
This launches three independent OS processes with separate SQLite WAL stores:
- **node1**: HTTP `http://127.0.0.1:8081`, gRPC `127.0.0.1:9081`, DB `data/node1/raftkv.db`
- **node2**: HTTP `http://127.0.0.1:8082`, gRPC `127.0.0.1:9082`, DB `data/node2/raftkv.db`
- **node3**: HTTP `http://127.0.0.1:8083`, gRPC `127.0.0.1:9083`, DB `data/node3/raftkv.db`

Stop cleanly at any time:
```bash
./scripts/stop-cluster.sh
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

# Delete & List (with optional SQL-backed pagination)
curl -X DELETE http://127.0.0.1:8081/kv/user:1
curl "http://127.0.0.1:8081/kv?limit=50&offset=0"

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
- **Configuration Options**:
  - `MAX_GRPC_MSG_BYTES` / `--max-grpc-msg-bytes`: Configurable gRPC max send/receive frame size applied symmetrically to channels and server (default `67108864` / `64 MiB`; application-level snapshot payload limit defaults to `63 MiB`, reserving headroom for framing).
  - `CORS_ORIGINS` / `--cors-origins`: Comma-separated HTTP CORS allow-list (disabled by default; wildcard CORS is not enabled).
  - `GET /kv?limit=<n>&offset=<k>`: SQL-backed `LIMIT`/`OFFSET` pagination over sorted keys (`0 <= limit <= 10000`, `offset >= 0`; returns `400` on invalid bounds).
- **Security Notice**: HTTP REST and inter-node gRPC run unauthenticated over plaintext for local/isolated lab environments. Do **not** expose cluster HTTP or gRPC ports directly to untrusted networks without TLS/mTLS and authentication.

---

## Reproducible Demo & Benchmarks

### Automated Failover & Persistence Demo
```bash
./scripts/demo.sh
```
Demonstrates cluster boot, leader election, follower write forwarding, replication across all 3 SQLite WAL stores, `SIGKILL` leader crash, automatic re-election, writes during outage, crashed-node catch-up, and full-cluster restart persistence.

### Benchmark Driver
With a cluster running (`./scripts/run-cluster.sh`):
```bash
# 15s run, 8 concurrent workers, 70% writes / 30% reads
./scripts/benchmark.sh 15 8 70

# Or invoke the driver directly with custom parameters:
PYTHONPATH=. ./.venv/bin/python -m raftkv.bench \
  --duration=60 --interval=20 --concurrency=8 --write-pct=70
```

### Observed Benchmark Baseline
Measured on **Apple M1 (`8` CPU cores, `8 GB` RAM, macOS `27.2.1`, Python `3.12.16`)**, 3 local processes (`127.0.0.1`), `SNAPSHOT_THRESHOLD=500`, `key_space=200`, SQLite `journal_mode=WAL`, `synchronous=FULL`, `fullfsync=ON`:

| Scenario (`15s` unless noted) | Throughput | Avg | P50 | P95 | P99 | Max | Errors | CPU / Node | RSS / Node |
|---|---|---|---|---|---|---|---|---|---|
| `c=4`, `70%` write / `30%` read | `66.23 ops/s` | `60.34ms` | `60.18ms` | `92.65ms` | `103.52ms` | `114.71ms` | `0.00%` | `13.7–14.9%` | `41.8–45.6 MB` |
| `c=8`, `70%` write / `30%` read | `64.62 ops/s` | `123.42ms` | `121.54ms` | `180.01ms` | `199.51ms` | `245.79ms` | `0.00%` | `13.4–15.7%` | `42.8–46.2 MB` |
| `c=16`, `70%` write / `30%` read | `67.67 ops/s` | `235.41ms` | `233.27ms` | `360.04ms` | `467.24ms` | `597.07ms` | `0.00%` | `12.5–13.6%` | `42.9–60.7 MB` |
| `c=8`, `100%` writes | `38.57 ops/s` | `206.90ms` | `211.17ms` | `229.48ms` | `243.93ms` | `254.34ms` | `0.00%` | `10.6–13.7%` | `41.8–45.5 MB` |
| `c=8`, `100%` linearizable reads | `975.21 ops/s` | `8.20ms` | `8.13ms` | `9.96ms` | `13.53ms` | `31.81ms` | `0.00%` | `64.9–65.5%` | `51.3–61.0 MB` |
| `c=8`, `70/30` **60s sustained** | `65.13 ops/s` | `122.71ms` | `124.13ms` | `184.92ms` | `209.42ms` | `467.95ms` | `0.00%` | `13.4–16.2%` | `45.6–55.7 MB` |

---

## Docker Deployment

```bash
# Build and start 3-node cluster with persistent volumes
docker compose up -d --build

# Optional: include Prometheus (:9090) and Grafana (:3000)
docker compose --profile monitoring up -d --build

# Verify readiness and cluster status
docker compose ps
curl -sf http://localhost:8081/ready
curl -sf http://localhost:8081/cluster/status

# Stop containers while keeping persistent volumes
docker compose down
```

> **Warning:** Running `docker compose down -v` removes persistent cluster volumes and all stored data.

---

## Testing & Code Quality

```bash
./.venv/bin/ruff check .
./.venv/bin/mypy raftkv tests
./.venv/bin/pytest -v
# Or: make check
```

---

## Known Limitations

- **Portfolio / Lab Implementation**: HTTP REST and inter-node gRPC run unauthenticated over plaintext (`CORS_ORIGINS` is disabled by default). Deploy only inside isolated/trusted networks unless fronted by TLS/mTLS and authentication.
- **Static 3-Node Membership**: Dynamic cluster membership changes (`AddNode`/`RemoveNode`) are not implemented.
- **Single-Payload Snapshots**: Snapshot transfers use a single bounded gRPC message (`MAX_GRPC_MSG_BYTES=64 MiB`, `Config.max_snapshot_bytes=63 MiB`) rather than multi-chunk streaming.
- **Single Event Loop & GIL**: HTTP (`uvicorn`), gRPC (`grpc.aio`), and Raft share one `asyncio` event loop thread per node, bounding CPU-heavy read scaling.
