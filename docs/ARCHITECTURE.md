# Architecture & Raft Protocol Design

This document describes the Python 3.12+ architecture of **RaftKV**.

---

## High-Level System Architecture

```mermaid
flowchart TB
    Client["HTTP Clients / Web Dashboard"]
    subgraph Node1["Node 1 (asyncio loop + SQLite WAL)"]
        API1["FastAPI + Uvicorn :8081<br/>httpx Keep-Alive Forwarding"]
        SM1["Async StateMachine<br/>apply_ch + wait_applied"]
        Raft1["Asyncio Raft Engine<br/>asyncio.Lock + Per-Peer Rep Locks"]
        GRPC1["grpc.aio Transport :9081<br/>Pooled Channels"]
        Exec1["Single-Writer Executor<br/>ThreadPoolExecutor(max_workers=1)"]
        DB1[("SQLite WAL<br/>synchronous=FULL, fullfsync=ON")]
        API1 --> Raft1
        API1 --> SM1
        Raft1 --> SM1
        Raft1 <--> GRPC1
        Raft1 --> Exec1
        SM1 --> Exec1
        Exec1 --> DB1
    end
    Client --> API1
    GRPC1 <-->|"gRPC Protobuf (raft.proto)"| Peers["Peer Nodes (node2 :9082, node3 :9083)"]
```

---

## Core Components

### 1. Raft Consensus Engine (`raftkv/raft/`)
Implemented from scratch in `asyncio` following the Raft specification:
- **Roles & Terms (`engine.py`, `types.py`)**: `Follower`, `Candidate`, `Leader` with monotonic `current_term` and single-vote-per-term `voted_for` persisted synchronously before acknowledging RPCs.
- **State & Synchronization**: All mutable consensus state is guarded by a single `asyncio.Lock` that is **never held** across network RPC `await`s or `apply_ch.put()`.
- **Leader Election**: Randomized election timeouts (`300ms–600ms` default) with injectable clock and seeded RNG. `RequestVote` enforces log up-to-date verification (§5.4.1).
- **Leader No-Op**: On winning an election, the new leader appends `CommandType.NOOP` in its current term for §5.4.2 indirect commitment and §6.4 `ReadIndex` readiness.
- **Log Replication & Fast Rollback**: `AppendEntries` checks `prev_log_index`/`prev_log_term`, truncates conflicting suffixes before appending, returns `conflict_term`/`conflict_index` fast-rollback hints, clamps `commit_index` per Figure 2 Rule 5, and ignores stale rejections (`prev_log_index < match_index`).
- **Per-Peer Replication Serialization**: `_peer_rep_locks` + `_peer_rep_pending` serialize `AppendEntries` and `InstallSnapshot` transfers per peer so heartbeats, writes, and snapshots cannot overlap out of order.
- **Shielded Proposal Persistence**: `propose()` shields `append_logs([entry])` against mid-write `asyncio.CancelledError` so caller cancellation never desynchronizes disk and in-memory log state.
- **Linearizable Reads (`ReadIndex`)**: Confirms current-term commitment (triggering immediate replication if pending) and verifies quorum heartbeats before reading SQLite.
- **Snapshots & Compaction**: `snapshot(index, data)` validates `max_snapshot_bytes` (`63 MiB` default), persists the snapshot and compacts `raft_log <= index` atomically, and ships snapshots to lagging followers via `InstallSnapshot`.

### 2. Inter-Node gRPC Transport (`proto/raft/v1/raft.proto`, `raftkv/transport/grpc_transport.py`)
Defines `RaftService` with `RequestVote`, `AppendEntries`, and `InstallSnapshot`:
- Uses `grpc.aio.server()` and pooled `grpc.aio.insecure_channel` stubs.
- Enforces symmetric `grpc.max_send_message_length` and `grpc.max_receive_message_length` across client channels and server via `MAX_GRPC_MSG_BYTES` (default `64 MiB`) and rejects oversized snapshot payloads explicitly (`ValueError` / HTTP `413`).
- Normalizes `:port` listen addresses to `0.0.0.0:port` for container deployment and enforces per-RPC `timeout` deadlines.

### 3. Persistent SQLite WAL Storage (`raftkv/storage/sqlite_store.py`)
Each node owns an isolated SQLite database (`raftkv.db`) with four tables:
- `raft_meta`: `hard_state`, `snapshot_meta`, and `snapshot_data`
- `raft_log`: Raft log entries indexed by `idx INTEGER PRIMARY KEY`
- `kv`: Committed key-value pairs (`k TEXT PRIMARY KEY`)
- `kv_meta`: `last_applied` index for idempotent crash recovery

Configured with `PRAGMA journal_mode=WAL`, `PRAGMA synchronous=FULL`, `PRAGMA fullfsync=ON`, and `PRAGMA busy_timeout=5000`. All queries run on a dedicated single-thread `ThreadPoolExecutor(max_workers=1)` so hardware `fsync` never stalls the `asyncio` event loop.

### 4. Async State Machine & FastAPI Server (`raftkv/kv/`)
- **State Machine (`state_machine.py`)**: Consumes `ApplyMsg` events sequentially, retries transient OS/SQLite lock errors with bounded backoff `(0.02, 0.05, 0.10)`, and enters fail-stop mode on permanent storage failures (never skipping a committed index, failing pending `wait_applied` callers with `StateMachineApplyError`, and marking `/ready` as `503`).
- **Recovery**:
  - *Normal restart*: `Raft.create()` reloads `HardState`, `Snapshot`, and uncompacted logs; `StateMachine.create()` resumes from `kv_meta['last_applied']`.
  - *Interrupted snapshot recovery*: If a node crashes after `InstallSnapshot` saves a snapshot before the KV table restores it, `StateMachine.create()` detects `snap.last_included_index > last_applied` on startup and restores `kv` atomically.
- **HTTP Server (`api.py`, `dashboard.py`, `metrics.py`)**:
  - Forwards writes/deletes and linearizable reads to the leader over pooled `httpx.AsyncClient` (`11s` timeout).
  - Pre-checks `StateMachine.failure_reason` on leader before proposing.
  - Exposes Prometheus `/metrics`, XSS-escaped `/dashboard`, and default-off CORS (`CORS_ORIGINS`).

---

## Raft Consensus Diagrams

### Node State Machine & Elections

```mermaid
stateDiagram-v2
    [*] --> Follower: Startup / Restore SQLite
    Follower --> Candidate: Election timeout elapsed
    Candidate --> Candidate: Split vote / timeout (term++)
    Candidate --> Leader: Majority RequestVote grants (+ appends No-Op)
    Candidate --> Follower: Higher term or AppendEntries from leader
    Leader --> Follower: Higher term discovered
```

### Write Replication, Leader Crash & Recovery Flow

```mermaid
sequenceDiagram
    participant C as Client
    participant N1 as Node 1 (Leader T1)
    participant N2 as Node 2 (Follower)
    participant N3 as Node 3 (Follower)

    C->>N1: PUT /kv/user:1 {"value":"Abid"}
    N1->>N1: Persist entry to SQLite raft_log (shielded)
    par Replicate over grpc.aio
        N1->>N2: AppendEntries(idx, term=1)
        N1->>N3: AppendEntries(idx, term=1)
    end
    N2-->>N1: Success (majority reached)
    N1->>N1: Commit & apply to SQLite kv
    N1-->>C: 200 OK (committed)

    Note over N1: Node 1 crashes (SIGKILL)
    Note over N2,N3: Election timeout expires
    N3->>N2: RequestVote(term=2)
    N2-->>N3: VoteGranted=true
    Note over N3: Node 3 becomes Leader (Term 2) + appends No-Op

    C->>N2: PUT /kv/after_crash {"value":"ok"}
    N2->>N3: Forward HTTP write to Leader
    N3->>N2: AppendEntries(term=2)
    N2-->>N3: Success
    N3-->>C: 200 OK

    Note over N1: Node 1 restarts from SQLite WAL
    N3->>N1: AppendEntries / InstallSnapshot(term=2)
    N1->>N1: Step down to Follower & catch up
```
