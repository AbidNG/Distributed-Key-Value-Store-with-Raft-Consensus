# Python Implementation Architecture & Migration Guide

This document describes the Python 3.12+ native implementation of **RaftKV** located under [`python/`](../python) on the `python-migration` branch. The original Go implementation and `v1.0.0` release remain completely intact.

---

## Architecture Overview

```mermaid
flowchart TB
    Client["HTTP Clients / Dashboard"]
    subgraph PyNode["Python RaftKV Node (asyncio loop)"]
        API["FastAPI + Uvicorn (:8081)<br/>httpx Keep-Alive Forwarding"]
        SM["Async StateMachine<br/>apply_ch + wait_applied"]
        Raft["Asyncio Raft Engine<br/>asyncio.Lock + Task Registry"]
        GRPC["grpc.aio Transport (:9081)<br/>Pooled Channels"]
        Exec["Dedicated Single-Writer Executor<br/>ThreadPoolExecutor(max_workers=1)"]
        DB[("SQLite WAL<br/>synchronous=FULL, fullfsync=ON")]
        API --> Raft
        API --> SM
        Raft --> SM
        Raft <--> GRPC
        Raft --> Exec
        SM --> Exec
        Exec --> DB
    end
    Client --> API
    GRPC <-->|"gRPC Protobuf (raft.proto)"| Peers["Peer Nodes (node2, node3)"]
```

---

## Go-to-Python Component Mapping

| Subsystem | Go Original | Python Implementation |
|---|---|---|
| Protobuf & gRPC Contract | `proto/raft/v1/raft.proto`, `*.pb.go` | Same `raft.proto` -> `python/raftkv/proto/raft_pb2*.py` |
| Raft Types & Config | `internal/raft/types.go` | `python/raftkv/raft/types.py` |
| Storage Interface | `internal/raft/storage.go` | `python/raftkv/raft/storage.py` |
| RPC Payloads & Transport Interface | `internal/raft/rpc.go` | `python/raftkv/raft/rpc.py` |
| Core Consensus Engine | `internal/raft/raft.go` | `python/raftkv/raft/engine.py` |
| Embedded Storage | `internal/storage/bolt_store.go` (BoltDB) | `python/raftkv/storage/sqlite_store.py` (SQLite WAL) |
| gRPC Transport | `internal/transport/grpc_transport.go` | `python/raftkv/transport/grpc_transport.py` (`grpc.aio`) |
| KV State Machine | `internal/kv/command.go` | `python/raftkv/kv/state_machine.py` |
| HTTP Server & Forwarding | `internal/kv/server.go` (`net/http`) | `python/raftkv/kv/api.py` (`FastAPI` + `uvicorn` + `httpx`) |
| Request/Response Schemas | Inline Go structs | `python/raftkv/kv/models.py` (`Pydantic v2`) |
| Metrics & Dashboard | `internal/kv/metrics.go`, `dashboard.go` | `python/raftkv/kv/metrics.py` (`prometheus_client`), `dashboard.py` |
| Node Entrypoint | `cmd/raftkv/main.go` | `python/raftkv/main.py` |
| Benchmark Driver | `cmd/raftkv-bench/main.go` | `python/raftkv/bench.py` |

---

## Consensus Implementation (`python/raftkv/raft/engine.py`)

- **State & Synchronization**: All mutable consensus state (`_current_term`, `_voted_for`, `_log`, `_commit_index`, `_last_applied`, `_state`, `_next_index`, `_match_index`, `_waiters`) is guarded by a single `asyncio.Lock`. The lock is **never held** across network RPC `await`s or `apply_ch.put`.
- **Elections & Safety**:
  - Randomized election timeouts (`[election_timeout_min, election_timeout_max]`) using per-node seeded `random.Random` and injectable `Config.clock` for deterministic testing.
  - `handle_request_vote` enforces term monotonicity, single vote per term, and Raft §5.4.1 log up-to-date verification.
  - `become_leader_locked` appends a `CommandType.NOOP` entry in the current term, enabling §5.4.2 indirect commitment of prior-term entries and §6.4 `ReadIndex` readiness.
- **Log Replication & Rollback**:
  - `handle_append_entries` implements `prev_log_index`/`prev_log_term` verification, suffix truncation before log append, `conflict_term`/`conflict_index` fast rollback, and Figure 2 Rule 5 (`commit_index = min(leader_commit, prev_index + len(entries))`).
  - `_replicate_to_peer` ignores stale rejections (`prev_log_index < match_index[peer]`) and clamps `next_index >= match_index + 1`.
- **Per-Peer Replication Serialization**: Each peer (`_peer_rep_locks` + `_peer_rep_pending`) serializes `AppendEntries` / `InstallSnapshot` replication so overlapping heartbeats, proposals, and snapshot transfers never race out-of-order RPCs to the same follower.
- **State-Machine Fail-Stop & Retry**: `StateMachine` retries only transient storage errors (`sqlite3.OperationalError` lock/busy, `EAGAIN`, `EBUSY`, `EINTR`, `BlockingIOError`, `TimeoutError`) with bounded backoff. Permanent storage errors immediately halt further state-machine progression (`failure_reason`), mark `/ready` as `503 Service Unavailable`, fail waiting clients with `StateMachineApplyError`, and never advance `applied_index` past an unapplied committed entry.
- **Persistence Before Acknowledgment**: `HardState`, log truncations/appends, and snapshots are persisted to `SQLiteStore` **before** mutating in-memory consensus state or acknowledging RPCs. `propose()` shields `append_logs()` against `asyncio.CancelledError` so caller cancellation cannot tear in-flight SQLite writes vs. in-memory log state. Storage failures abort vote grants, elections, and log updates safely.
- **Task Tracking & Shutdown**: Every background loop and fan-out RPC task is tracked in `_loop_tasks` / `_rpc_tasks` and cleanly cancelled/awaited on `stop()`.

---

## Storage Design (`python/raftkv/storage/sqlite_store.py`)

- **Tables**: `raft_meta` (`hard_state`, `snapshot_meta`, `snapshot_data`), `raft_log` (`idx INTEGER PRIMARY KEY`, `term`, `cmd_type`, `data`), `kv` (`k`, `v`), and `kv_meta` (`last_applied`).
- **Durability**: Configured with `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=FULL`, `PRAGMA fullfsync=ON` (matching BoltDB `F_FULLFSYNC` on macOS NVMe), and `PRAGMA busy_timeout=5000`. Every write executes inside an explicit `BEGIN IMMEDIATE` / `COMMIT` / `ROLLBACK` transaction.
- **Non-Blocking Execution**: All `sqlite3` calls run on a dedicated single-thread `ThreadPoolExecutor(max_workers=1)` via `loop.run_in_executor`. This preserves SQLite thread affinity (`check_same_thread=True`), eliminates `SQLITE_BUSY` write contention, and prevents synchronous `fsync` calls from stalling the `asyncio` event loop.

---

## RPC Transport (`python/raftkv/transport/grpc_transport.py`)

- Uses `grpc.aio.server()` and pooled `grpc.aio.insecure_channel` stubs compiled from `proto/raft/v1/raft.proto`.
- Configures matching `grpc.max_send_message_length` and `grpc.max_receive_message_length` on both server and client channels via `MAX_GRPC_MSG_BYTES` / `--max-grpc-msg-bytes` (default `64 MiB`), enforcing an explicit snapshot payload ceiling (`max_message_bytes - 64 KiB` header reserve) before transfer or creation rather than truncating or hitting gRPC's 4 MiB default limit.
- Enforces per-RPC `timeout` deadlines on every outbound `RequestVote`, `AppendEntries`, and `InstallSnapshot` call.
- Normalizes `:port` listen addresses to `0.0.0.0:port` for container compatibility.
- Tracks `rpc_requests` and `rpc_failures` by RPC method and closes all open channels cleanly on `stop()`.

---

## Recovery Behavior

1. **Normal Node Restart**: `Raft.create()` reloads persisted `HardState`, `Snapshot`, and uncompacted `raft_log` entries from SQLite; `StateMachine.create()` reloads `kv_meta['last_applied']` and skips already-applied indices idempotently.
2. **Interrupted Snapshot Recovery**: If a node crashes after `HandleInstallSnapshot` saves a snapshot (and compacts `raft_log <= last_included_index`) before `StateMachine` applies it to `kv`, `StateMachine.create()` detects `snap.last_included_index > last_applied` on startup and restores `kv` atomically from `snap.data`.
3. **Graceful Shutdown**: `main.py` catches `SIGINT`/`SIGTERM`, stops HTTP (`uvicorn` + `httpx.AsyncClient`), stops `Raft` loops, stops `StateMachine`, closes `GRPCTransport` channels, and runs `PRAGMA wal_checkpoint(TRUNCATE)` before closing SQLite.

---

## Benchmark Methodology

- **Equivalent Environment**: Both Go and Python 3-node clusters ran on the exact same machine (`Apple M1`, `8` cores, `8 GB` RAM, `macOS 27.2.1`), using local ports `18081..18083` (HTTP) and `19081..19083` (gRPC), `SNAPSHOT_THRESHOLD=500`, `key_space=200`, and `F_FULLFSYNC` enabled on both BoltDB (`NoSync=false`) and SQLite (`synchronous=FULL`, `fullfsync=ON`).
- **Shared Workload Driver**: `python -m raftkv.bench` executed identical concurrency (`4`, `8`, `16`), write/read mixes (`70/30`, `100/0`, `0/100`), 15s burst runs, 60s sustained runs, and leader-crash / follower-catchup recovery probes, cross-checked against `go run ./cmd/raftkv-bench`.
- **Key Takeaway**:
  - Go significantly leads on **CPU efficiency, memory footprint (~23–25 MB vs ~42–65 MB RSS), and CPU-bound linearizable reads (`1,502` vs `975` ops/s via `bench.py`; up to `15,881` ops/s from Go's multi-threaded client)**.
  - Under write-heavy `F_FULLFSYNC` workloads, SQLite's sequential WAL appends achieved higher local commit throughput (`64.62` vs `40.36` ops/s at `c=8, 70/30`) than BoltDB's B+tree CoW page shadowing, at the cost of higher CPU (`13–16%` vs `4–6%`) and larger DB file footprint (`~4.0 MB` WAL vs `0.5 MB`).

---

## Known Migration Limitations

1. **Single-Process Event Loop & GIL**: Each Python node runs HTTP (`uvicorn`), gRPC (`grpc.aio`), and Raft consensus on one `asyncio` event loop thread, increasing CPU usage and limiting peak read throughput relative to Go.
2. **No Write Group-Commit Batching**: Like the Go baseline, each `PUT`/`DELETE` performs an individual log append + `fsync`, bounding write throughput.
3. **Static 3-Node Membership**: Dynamic cluster membership changes (`AddNode`/`RemoveNode`) are not implemented.
4. **Lab-Only Plaintext Transport & Auth**: Inter-node gRPC and REST HTTP traffic run without TLS/mTLS or bearer authentication (`CORS_ORIGINS` is disabled by default and should remain allow-listed). **Deploy only inside isolated, trusted lab or container networks**; put TLS/mTLS, authentication, and network-policy isolation in front of HTTP and gRPC endpoints before exposing them to untrusted networks.
5. **Single-Payload Snapshots**: Snapshot installation sends the compacted snapshot in a single bounded gRPC message up to `MAX_GRPC_MSG_BYTES` (`64 MiB` default, `63 MiB` payload limit); datasets exceeding that limit require increasing `MAX_GRPC_MSG_BYTES` or adding chunked snapshot streaming.
