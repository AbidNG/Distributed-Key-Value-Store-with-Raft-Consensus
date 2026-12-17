# REST API Documentation

Every node exposes the full FastAPI HTTP REST API (default local ports `8081`, `8082`, `8083` or Docker host ports `8081`, `8082`, `8083`).

If a client sends a write (`PUT`, `POST`, `DELETE`) or linearizable read (`GET`) to a follower node, the follower transparently forwards the request to the current Raft leader and includes `X-Raft-Leader` and `X-Raft-Forwarded-By` response headers. Pass `?redirect=true` to receive `307 Temporary Redirect` with a `Location` header instead.

---

## Key-Value Endpoints

### 1. Store or Update Key (`PUT /kv/{key}`)

Stores a new key-value pair or updates an existing key. Acknowledged only after Raft majority replication, commitment, and durable SQLite WAL application.

**Request**
```http
PUT /kv/user:1
Content-Type: application/json

{
  "value": "Abid"
}
```

**Response (`200 OK`)**
```json
{
  "index": 2,
  "leader_id": "node1",
  "term": 1,
  "key": "user:1",
  "value": "Abid"
}
```

---

### 2. Retrieve Value (`GET /kv/{key}`)

Retrieves the value for `key`. By default, performs a linearizable read via the current leader (`ReadIndex` quorum heartbeat check). Pass `?local=true` to read directly from the queried node's local SQLite state machine (useful for verifying convergence across replicas).

**Request**
```http
GET /kv/user:1
```

**Response (`200 OK`)**
```json
{
  "key": "user:1",
  "value": "Abid"
}
```

**Response (`404 Not Found`)**
```json
{
  "error": "key not found",
  "key": "user:1"
}
```

---

### 3. Delete Key (`DELETE /kv/{key}`)

Removes `key` from the distributed store through Raft consensus.

**Request**
```http
DELETE /kv/user:1
```

**Response (`200 OK`)**
```json
{
  "deleted": true,
  "index": 3,
  "leader_id": "node1",
  "term": 1,
  "key": "user:1"
}
```

---

### 4. List Keys (`GET /kv`)

Lists stored keys and values in sorted lexicographical order.
- Supports `?limit=<n>&offset=<k>` SQL-backed `LIMIT`/`OFFSET` pagination (`0 <= limit <= 10000`, `offset >= 0`; returns `400` on invalid bounds).
- Supports `?local=true` to inspect local state on a specific node.

**Response (`200 OK`)**
```json
{
  "count": 1,
  "items": {
    "user:1": "Abid"
  },
  "keys": [
    "user:1"
  ]
}
```

---

## Cluster & Monitoring Endpoints

| Method | Endpoint | Purpose |
|---|---|---|
| `GET` | `/cluster/status` | Cluster-wide health (`healthy`/`degraded`/`unhealthy`), current leader, term, commit/applied indices, metrics, and per-node summaries |
| `GET` | `/cluster/leader` | Current leader ID, HTTP address, Raft gRPC address, and term (`503` if no leader) |
| `GET` | `/cluster/nodes` | Detailed status and leader replication progress (`next_index`, `match_index`) for all nodes |
| `GET` | `/cluster/node` | Local node state without querying peers |
| `POST` | `/cluster/snapshot` | Triggers immediate state machine snapshot and log compaction on the queried node (`413` if payload exceeds `Config.max_snapshot_bytes`) |
| `GET` | `/health` | Lightweight liveness check (`200 OK`) |
| `GET` | `/ready` | Readiness check (`200 OK` when node is active, state machine is healthy, and cluster has an elected leader; `503` otherwise) |
| `GET` | `/metrics` | Prometheus text exposition format metrics |
| `GET` | `/dashboard` (or `/`) | Interactive real-time cluster monitoring dashboard & KV explorer |

---

## Error Codes

- `400 Bad Request`: Empty key, invalid pagination parameters, or malformed JSON body
- `404 Not Found`: Key does not exist
- `413 Payload Too Large`: Request body exceeds 1 MiB or snapshot exceeds configured limit
- `502 Bad Gateway`: Follower failed to forward request to the leader
- `503 Service Unavailable`: No leader elected, leadership lost during proposal, or state machine halted due to permanent storage failure
- `504 Gateway Timeout`: Proposal or `ReadIndex` timed out before quorum confirmation
