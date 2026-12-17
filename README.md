# Distributed Key-Value Store with Raft Consensus (`RaftKV`)

A fault-tolerant, distributed key-value database implemented from scratch in **Go**, using the **Raft consensus algorithm** over **gRPC**, **BoltDB (`bbolt`)** for ACID persistent storage, and an **HTTP REST API** with an embedded real-time monitoring dashboard.

---

## Features

- **From-Scratch Raft Consensus**: Leader election, randomized timeouts, split-vote handling, `RequestVote`, `AppendEntries` with `ConflictTerm`/`ConflictIndex` fast rollback, majority commitment (§5.4.2), leader no-op, and linearizable reads (`ReadIndex`).
- **Snapshots & Log Compaction**: Automatic and manual state machine snapshots (`InstallSnapshot` RPC), atomic BoltDB log prefix compaction, and crash recovery for interrupted snapshot installations.
- **Durable Storage per Node**: Isolated BoltDB database per node persisting `currentTerm`, `votedFor`, Raft log entries, snapshots, and committed KV state.
- **HTTP REST API + Follower Forwarding**: `PUT`, `GET`, `DELETE`, and `GET /kv` operations transparently forwarded from followers to the current leader.
- **Observability**: Built-in web dashboard (`/dashboard`), `/cluster/status`, `/cluster/leader`, `/cluster/nodes`, and Prometheus `/metrics` (plus an optional Prometheus + Grafana Docker Compose profile).

---

## Architecture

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
  | BoltDB (n1)   |         | BoltDB (n2)   |         | BoltDB (n3)   |
  +---------------+         +---------------+         +---------------+
```

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the Mermaid architecture diagram and Raft protocol decisions, and [docs/API.md](docs/API.md) for the complete REST API reference.

---

## Project Structure

```
cmd/raftkv/main.go            Node binary entrypoint (flags & env vars)
cmd/raftkv-bench/main.go      Load & latency/resource benchmark tool
proto/raft/v1/raft.proto      Protobuf / gRPC service definitions
internal/raft/                Core Raft consensus state machine & chaos tests
internal/storage/             BoltDB persistence & snapshot storage
internal/transport/           gRPC inter-node transport
internal/kv/                  KV state machine, REST API, metrics, dashboard
internal/cluster/             End-to-end 3-node gRPC+BoltDB+HTTP integration tests
scripts/                      Cluster runners, demo, and failure simulations
monitoring/                   Prometheus & Grafana configuration
docs/                         Architecture & REST API documentation
```

---

## Complete Setup Guide (Clone to Running Cluster)

### Prerequisites
- **Git**
- **Go 1.26+** (verified with Go `1.27.5`)
- **Docker & Docker Compose** (optional, for containerized deployment)
- **`python3`** and **`curl`** (used by helper shell scripts in `scripts/`)

### Option A: Run Locally (3 Independent OS Processes)

1. **Clone the repository and enter the directory**
   ```bash
   git clone https://github.com/AbidNG/Distributed-Key-Value-Store-with-Raft-Consensus.git
   cd Distributed-Key-Value-Store-with-Raft-Consensus
   ```

2. **Verify dependencies and run the test suite**
   ```bash
   go test -count=1 -race ./...
   ```

3. **Build and launch the 3-node cluster**
   ```bash
   make run-cluster
   ```
   This starts:
   - `node1`: HTTP `http://127.0.0.1:8081`, gRPC `127.0.0.1:9081`, DB `data/node1/raftkv.db`
   - `node2`: HTTP `http://127.0.0.1:8082`, gRPC `127.0.0.1:9082`, DB `data/node2/raftkv.db`
   - `node3`: HTTP `http://127.0.0.1:8083`, gRPC `127.0.0.1:9083`, DB `data/node3/raftkv.db`

4. **Open the live monitoring dashboard**
   Visit **http://127.0.0.1:8081/dashboard** in your browser.

5. **Read, write, update, and delete via REST**
   ```bash
   # Store a key (forwarded to leader automatically if sent to a follower)
   curl -X PUT http://127.0.0.1:8081/kv/user:1 \
     -H "Content-Type: application/json" \
     -d '{"value": "Abid"}'

   # Linearizable read
   curl http://127.0.0.1:8082/kv/user:1

   # Update the key
   curl -X PUT http://127.0.0.1:8083/kv/user:1 \
     -H "Content-Type: application/json" \
     -d '{"value": "Abid Khan"}'

   # List all keys
   curl http://127.0.0.1:8081/kv

   # Delete the key
   curl -X DELETE http://127.0.0.1:8081/kv/user:1

   # Cluster health & leader status
   curl http://127.0.0.1:8081/cluster/status
   curl http://127.0.0.1:8081/cluster/leader
   ```

6. **Run the automated failure & recovery demo**
   ```bash
   make stop-cluster
   make demo
   ```

7. **Stop the cluster when finished**
   ```bash
   make stop-cluster
   ```

### Option B: Run with Docker Compose

```bash
# Start the 3-node cluster
docker compose up -d --build

# Optional: include Prometheus (:9090) and Grafana (:3000)
docker compose --profile monitoring up -d --build

# Verify cluster health
curl http://localhost:8081/cluster/status

# Tear down cluster and persistent volumes
docker compose down -v
```

---

## Automated Tests & Validation Matrix

Run all unit, fault-injection, chaos, and end-to-end cluster tests with the Go race detector:

```bash
go test -count=1 -race -v ./...
```

### Verified in This Environment (macOS `darwin/arm64`, Go `1.27.5`)
- `go vet ./...` — passed (`0` issues)
- `go test -count=1 -race ./...` — **27/27 tests passed** across:
  - `internal/storage` (2 tests): BoltDB hard state, log append/truncation, snapshot persistence, and restore.
  - `internal/raft` (11 tests): initial election, leader crash re-election, follower crash & catch-up, majority/minority partitions, concurrent proposals across multiple elections, `InstallSnapshot`, `ReadIndex` rejection on partitioned leader, Figure 2 Rule 5 safety against uncommitted tail commits, storage `ENOSPC`/I/O failure safety, interrupted/retried `InstallSnapshot`, and chaos testing (`25%` RPC drops, `0–25ms` random RPC delays, repeated leader crashes).
  - `internal/cluster` (14 tests): REST CRUD & follower forwarding, leader crash & recovery, follower crash & catch-up, network partition, multiple elections, concurrent writes, full-cluster restart persistence, snapshot compaction & recovery, linearizable reads during partition/leader change, interrupted snapshot recovery, simultaneous writes during leader changes, duplicate/retried client requests, graceful shutdown & restart of every node, and snapshots under concurrent writes.
- `make demo` ([scripts/demo.sh](file:///Users/apple/Distributed-Key-Value-Store-with-Raft-Consensus/scripts/demo.sh)) — verified end-to-end against 3 live OS processes (`SIGKILL` on leader, automatic re-election, writes during outage, node restart, 3-node convergence).
- Static Linux build (`CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" ./cmd/raftkv`) — verified compilation of the container binary target.
- **30-minute sustained soak test** (`make bench-30m`) & concurrency/read-write matrix — executed against 3 live OS processes with BoltDB `fsync` enabled (`0` errors, `98` automatic snapshot compactions, no error logs).

### Not Executed in This Environment
- **Docker Compose multi-container run**: `docker` / `docker compose` is not installed on this host, so live container orchestration (`docker compose up -d --build`) has not been executed here and must be verified on a Docker-enabled machine.

---

## Measured Benchmark Results

### Test Environment
- **Hardware**: Apple M1, `8` CPU cores, `8 GB` RAM
- **OS**: macOS `27.2.1` (`Darwin 27.2.0 arm64`)
- **Go Toolchain**: `go1.27.5` (`darwin/arm64`)
- **Cluster Topology**: 3 independent local `raftkv` OS processes (`127.0.0.1:8081..8083` HTTP, `127.0.0.1:9081..9083` gRPC)
- **Storage Engine**: BoltDB (`go.etcd.io/bbolt v1.5.1`) with `fsync` enabled (`NoSync=false`, macOS `F_FULLFSYNC`) and `SNAPSHOT_THRESHOLD=500`
- **Benchmark Driver**: [cmd/raftkv-bench](file:///Users/apple/Distributed-Key-Value-Store-with-Raft-Consensus/cmd/raftkv-bench/main.go)

### 1. 30-Minute Sustained Soak Test (`8` workers, `70%` PUT / `30%` GET)

```bash
make run-cluster
make bench-30m
make stop-cluster
```

| Metric | Measured Value (30m Soak) |
|---|---|
| Duration | `30m0.141s` |
| Concurrency | `8` workers (`70%` PUT writes / `30%` linearizable GET reads) |
| Total Operations | `69,860` (`48,901` writes, `20,959` reads, `0` errors) |
| Throughput | `38.81 ops/sec` |
| Latency (Average) | `206.1ms` |
| Latency (P95) | `314.7ms` |
| Latency (P99) | `364.5ms` |
| Latency (Max) | `720.9ms` |
| Leader Compactions | `98` automatic snapshot/log compactions (`0` `ERROR` logs) |

**5-Minute Checkpoint Stability (No Memory Leak or Latency Drift):**

| Checkpoint | Interval Throughput | Avg Latency | P95 | P99 | Errors | RSS (`node1` / `node2` / `node3`) | BoltDB Size |
|---|---|---|---|---|---|---|---|
| `5m0s` | `40.07 ops/sec` | `199.6ms` | `305.2ms` | `347.5ms` | `0` | `23.78 / 24.70 / 23.31 MB` | `0.50 MB` each |
| `10m0s` | `38.39 ops/sec` | `208.4ms` | `318.9ms` | `384.2ms` | `0` | `21.62 / 22.50 / 21.81 MB` | `0.50 MB` each |
| `15m0s` | `38.69 ops/sec` | `206.8ms` | `314.4ms` | `354.1ms` | `0` | `21.58 / 22.80 / 21.77 MB` | `0.50 MB` each |
| `20m0s` | `38.44 ops/sec` | `208.1ms` | `317.8ms` | `365.8ms` | `0` | `21.64 / 22.48 / 21.62 MB` | `0.50 MB` each |
| `25m0s` | `38.93 ops/sec` | `205.5ms` | `312.7ms` | `368.1ms` | `0` | `21.91 / 22.50 / 21.77 MB` | `0.50 MB` each |
| `30m0s` | `38.33 ops/sec` | `208.7ms` | `319.9ms` | `373.4ms` | `0` | `21.92 / 22.39 / 21.94 MB` | `0.50 MB` each |

Final CPU usage at end of 30m run: `node1=4.5%`, `node2 (leader)=8.3%`, `node3=4.6%`.

### 2. Concurrency & Read/Write Ratio Matrix (10s runs)

| Concurrency | Workload | Ops | Throughput | Avg Latency | P95 | P99 | Errors |
|---|---|---|---|---|---|---|---|
| `4` | `70%` write / `30%` read | `383` | `38.04 ops/sec` | `104.9ms` | `167.6ms` | `187.7ms` | `0` |
| `8` | `70%` write / `30%` read | `412` | `40.61 ops/sec` | `195.8ms` | `306.2ms` | `347.3ms` | `0` |
| `16` | `70%` write / `30%` read | `401` | `38.74 ops/sec` | `406.1ms` | `592.3ms` | `666.8ms` | `0` |
| `8` | `100%` write | `306` | `30.07 ops/sec` | `264.4ms` | `345.5ms` | `389.3ms` | `0` |
| `8` | `100%` linearizable read | `158,831` | `15,881.51 ops/sec` | `500µs` | `900µs` | `1.3ms` | `0` |

---

## Known Limitations

1. **No Write Batching / Group Commit**: Each `PUT`/`DELETE` invokes individual synchronous BoltDB `Update` transactions (`F_FULLFSYNC` on macOS APFS) on the leader and quorum followers, bounding write throughput (~42 ops/sec on macOS SSD with fsync). Batching log proposals would significantly increase throughput.
2. **Static Cluster Membership**: Nodes are configured statically via `--peers` / `RAFT_PEERS`; dynamic runtime membership changes (`AddNode` / `RemoveNode` joint consensus) are not implemented.
3. **Unauthenticated Plaintext Transport**: Inter-node gRPC and client HTTP traffic currently run without TLS/mTLS or API authentication (intended for trusted/internal lab networks).
4. **In-Memory Log Cache**: Uncompacted Raft log entries are mirrored in memory alongside BoltDB; keeping `SNAPSHOT_THRESHOLD` enabled (default `500`) bounds memory usage.
5. **Single-Key Operations**: Transactions spanning multiple keys (multi-key atomic compare-and-swap or batches) are not supported.

---

## Failure Simulation Scripts

With a local cluster running (`make run-cluster`):
- `./scripts/simulate-leader-crash.sh`
- `./scripts/simulate-follower-crash.sh`
- `./scripts/simulate-partition.sh` (pass `--docker` for Docker network isolation)
- `./scripts/load-test.sh`

---

## Release Status (`v1.0.0` Checklist)

Feature development is frozen on `dev`. Before tagging `v1.0.0`, run Docker Compose validation on a Docker-enabled host:

```bash
docker compose up -d --build
curl -sf http://localhost:8081/cluster/status
curl -sf -X PUT http://localhost:8081/kv/release_check -H "Content-Type: application/json" -d '{"value":"ok"}'
curl -sf http://localhost:8082/kv/release_check
docker compose down -v
```

Once Docker validation succeeds, merge to `main` (if applicable) and tag the release:

```bash
git tag -a v1.0.0 -m "Release v1.0.0"
```
