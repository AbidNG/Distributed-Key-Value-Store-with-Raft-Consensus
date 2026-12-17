# Architecture & Raft Protocol Design

## High-Level System Architecture

```mermaid
flowchart TB
    Client["HTTP Clients / Dashboard"]
    subgraph Node1["Node 1 (Raft + BoltDB)"]
        HTTP1["HTTP REST API :8081"]
        SM1["KV State Machine"]
        Raft1["Raft Engine"]
        GRPC1["gRPC Transport :9081"]
        DB1[("BoltDB (node1)")]
        HTTP1 --> Raft1
        Raft1 --> SM1
        SM1 --> DB1
        Raft1 --> DB1
        Raft1 <--> GRPC1
    end
    subgraph Node2["Node 2 (Raft + BoltDB)"]
        HTTP2["HTTP REST API :8082"]
        SM2["KV State Machine"]
        Raft2["Raft Engine"]
        GRPC2["gRPC Transport :9082"]
        DB2[("BoltDB (node2)")]
        HTTP2 --> Raft2
        Raft2 --> SM2
        SM2 --> DB2
        Raft2 --> DB2
        Raft2 <--> GRPC2
    end
    subgraph Node3["Node 3 (Raft + BoltDB)"]
        HTTP3["HTTP REST API :8083"]
        SM3["KV State Machine"]
        Raft3["Raft Engine"]
        GRPC3["gRPC Transport :9083"]
        DB3[("BoltDB (node3)")]
        HTTP3 --> Raft3
        Raft3 --> SM3
        SM3 --> DB3
        Raft3 --> DB3
        Raft3 <--> GRPC3
    end

    Client --> HTTP1
    Client --> HTTP2
    Client --> HTTP3
    HTTP2 -. "Forward writes to Leader" .-> HTTP1
    HTTP3 -. "Forward writes to Leader" .-> HTTP1
    GRPC1 <--> GRPC2
    GRPC2 <--> GRPC3
    GRPC1 <--> GRPC3
```

---

## Core Components

### 1. Raft Consensus Engine (`internal/raft`)
Implemented from scratch following the Raft consensus specification:
- **Roles & Terms**: `Follower`, `Candidate`, `Leader` with monotonic `currentTerm` and single-vote-per-term `votedFor` persisted synchronously before answering RPCs.
- **Leader Election**: Randomized election timeouts (`300ms`–`600ms` by default) prevent split-vote livelocks. `RequestVote` enforces the log up-to-date check (`LastLogTerm` then `LastLogIndex`).
- **Leader No-Op**: On winning an election, the new leader appends a `CommandNoop` entry in its current term so any uncommitted entries from prior terms are indirectly committed promptly (Raft §5.4.2 / §8).
- **Log Replication & Fast Rollback**: `AppendEntries` verifies `PrevLogIndex` / `PrevLogTerm` and returns `ConflictTerm` and `ConflictIndex` hints so lagging or divergent followers rewind in $O(\text{terms})$ rather than one index per RTT.
- **Linearizable Reads**: `ReadIndex` verifies current-term commitment and confirms active quorum heartbeats before reading BoltDB, preventing stale reads from a partitioned leader.
- **Snapshots & Log Compaction**: `Snapshot(index, data)` atomically persists the serialized KV snapshot and truncates superseded log entries. Lagging followers whose `nextIndex <= snapshotIndex` receive `InstallSnapshot` RPCs.

### 2. Inter-Node gRPC Transport (`proto/raft/v1`, `internal/transport`)
Defines `RaftService` in `proto/raft/v1/raft.proto` with three RPCs:
- `RequestVote`
- `AppendEntries`
- `InstallSnapshot`

`GRPCTransport` maintains pooled gRPC client connections to peers and enforces per-RPC deadlines so crashed or partitioned nodes cannot stall healthy quorum communication.

### 3. Persistent Storage Engine (`internal/storage`)
Each node owns an isolated BoltDB database (`raftkv.db`) with four buckets:
- `raft_meta`: `hard_state` (`currentTerm`, `votedFor`), `snapshot_meta`, and `snapshot_data`
- `raft_log`: Raft log entries keyed by big-endian 8-byte `uint64` index
- `kv`: Committed key-value state machine data
- `kv_meta`: `last_applied` index for idempotent crash recovery

Every log mutation, snapshot save + prefix compaction, and KV apply + `last_applied` advance executes inside an ACID BoltDB `Update` transaction.

### 4. HTTP REST API & Dashboard (`internal/kv`)
- Transparently forwards writes and linearizable reads from followers to the current leader.
- Waits until the committed entry has been durably applied to BoltDB before returning `200 OK`.
- Serves `/metrics` (Prometheus text format) and `/dashboard` (live cluster health, term, commit/applied indices, replication progress, and interactive KV explorer).

---

## Raft Consensus Diagrams

### Node State Machine & Elections

```mermaid
stateDiagram-v2
    [*] --> Follower: Startup / Restore BoltDB
    Follower --> Candidate: Election timeout elapsed
    Candidate --> Candidate: Split vote / timeout (term++)
    Candidate --> Leader: Majority RequestVote grants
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
    N1->>N1: Persist entry to BoltDB raft_log
    par Replicate over gRPC
        N1->>N2: AppendEntries(idx, term=1)
        N1->>N3: AppendEntries(idx, term=1)
    end
    N2-->>N1: Success (majority reached)
    N1->>N1: Commit & apply to BoltDB kv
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

    Note over N1: Node 1 restarts from BoltDB
    N3->>N1: AppendEntries / InstallSnapshot(term=2)
    N1->>N1: Step down to Follower & catch up
```
