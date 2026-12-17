from __future__ import annotations

from prometheus_client import (
    CONTENT_TYPE_LATEST,
    CollectorRegistry,
    Counter,
    Gauge,
    Histogram,
    generate_latest,
)

from raftkv.raft.engine import Raft
from raftkv.raft.types import Role
from raftkv.storage.sqlite_store import SQLiteStore
from raftkv.transport.grpc_transport import GRPCTransport


class MetricsCollector:
    """Tracks operational counters and exports Prometheus text metrics on /metrics."""

    def __init__(self, node_id: str) -> None:
        self.node_id = node_id
        self.successful_writes: int = 0
        self.successful_reads: int = 0
        self.successful_deletes: int = 0
        self.failed_requests: int = 0
        self.forwarded_requests: int = 0

        self.registry = CollectorRegistry(auto_describe=True)

        self._raft_term = Gauge(
            "raft_term", "Current Raft term.", ["node"], registry=self.registry
        )
        self._raft_is_leader = Gauge(
            "raft_is_leader",
            "1 if this node is the Raft leader, 0 otherwise.",
            ["node"],
            registry=self.registry,
        )
        self._raft_role = Gauge(
            "raft_role",
            "Current Raft role (0=Follower, 1=Candidate, 2=Leader).",
            ["node"],
            registry=self.registry,
        )
        self._raft_commit_index = Gauge(
            "raft_commit_index",
            "Highest Raft log index known to be committed.",
            ["node"],
            registry=self.registry,
        )
        self._raft_last_applied = Gauge(
            "raft_last_applied",
            "Highest Raft log index applied to the state machine.",
            ["node"],
            registry=self.registry,
        )
        self._raft_last_log_index = Gauge(
            "raft_last_log_index",
            "Last Raft log index on this node.",
            ["node"],
            registry=self.registry,
        )
        self._raft_snapshot_index = Gauge(
            "raft_snapshot_index",
            "Last log index included in the latest snapshot.",
            ["node"],
            registry=self.registry,
        )
        self._raft_elections_started = Gauge(
            "raft_elections_started_total",
            "Total Raft elections started by this node.",
            ["node"],
            registry=self.registry,
        )
        self._raft_leader_elections = Gauge(
            "raft_leader_elections_total",
            "Total times this node became Raft leader.",
            ["node"],
            registry=self.registry,
        )
        self._raft_snapshots_created = Gauge(
            "raft_snapshots_created_total",
            "Total local log compaction snapshots created.",
            ["node"],
            registry=self.registry,
        )
        self._raft_snapshots_installed = Gauge(
            "raft_snapshots_installed_total",
            "Total snapshots installed from leader.",
            ["node"],
            registry=self.registry,
        )
        self._raft_rpc_requests = Gauge(
            "raft_rpc_requests_total",
            "Total outbound Raft gRPC requests.",
            ["node", "rpc"],
            registry=self.registry,
        )
        self._raft_rpc_failures = Gauge(
            "raft_rpc_failures_total",
            "Total failed outbound Raft gRPC requests.",
            ["node", "rpc"],
            registry=self.registry,
        )
        self._kv_keys_total = Gauge(
            "kv_keys_total",
            "Current number of keys stored in SQLite.",
            ["node"],
            registry=self.registry,
        )
        self._kv_writes = Counter(
            "kv_writes_success_total",
            "Total successful KV PUT operations.",
            ["node"],
            registry=self.registry,
        )
        self._kv_reads = Counter(
            "kv_reads_success_total",
            "Total successful KV GET operations.",
            ["node"],
            registry=self.registry,
        )
        self._kv_deletes = Counter(
            "kv_deletes_success_total",
            "Total successful KV DELETE operations.",
            ["node"],
            registry=self.registry,
        )
        self._kv_failed = Counter(
            "kv_requests_failed_total",
            "Total failed KV requests.",
            ["node"],
            registry=self.registry,
        )
        self._kv_forwarded = Counter(
            "kv_forwarded_requests_total",
            "Total requests forwarded from follower to leader.",
            ["node"],
            registry=self.registry,
        )
        self._proposal_latency = Histogram(
            "raft_proposal_duration_seconds",
            "Latency of Raft log proposal to state machine application.",
            ["node"],
            registry=self.registry,
        )
        self._read_index_latency = Histogram(
            "raft_read_index_duration_seconds",
            "Latency of Raft ReadIndex quorum verification.",
            ["node"],
            registry=self.registry,
        )

    def inc_write(self, duration_seconds: float | None = None) -> None:
        self.successful_writes += 1
        self._kv_writes.labels(node=self.node_id).inc()
        if duration_seconds is not None:
            self._proposal_latency.labels(node=self.node_id).observe(duration_seconds)

    def inc_read(self, read_index_seconds: float | None = None) -> None:
        self.successful_reads += 1
        self._kv_reads.labels(node=self.node_id).inc()
        if read_index_seconds is not None:
            self._read_index_latency.labels(node=self.node_id).observe(read_index_seconds)

    def inc_delete(self, duration_seconds: float | None = None) -> None:
        self.successful_deletes += 1
        self._kv_deletes.labels(node=self.node_id).inc()
        if duration_seconds is not None:
            self._proposal_latency.labels(node=self.node_id).observe(duration_seconds)

    def inc_failed(self) -> None:
        self.failed_requests += 1
        self._kv_failed.labels(node=self.node_id).inc()

    def inc_forwarded(self) -> None:
        self.forwarded_requests += 1
        self._kv_forwarded.labels(node=self.node_id).inc()

    async def render_prometheus(
        self, rf: Raft, store: SQLiteStore, transport: GRPCTransport
    ) -> tuple[bytes, str]:
        st = await rf.status()
        key_count = await store.key_count()

        role_val = int(Role.FOLLOWER)
        is_leader = 0
        if st.role == Role.LEADER.label:
            role_val = int(Role.LEADER)
            is_leader = 1
        elif st.role == Role.CANDIDATE.label:
            role_val = int(Role.CANDIDATE)

        self._raft_term.labels(node=st.id).set(st.term)
        self._raft_is_leader.labels(node=st.id).set(is_leader)
        self._raft_role.labels(node=st.id).set(role_val)
        self._raft_commit_index.labels(node=st.id).set(st.commit_index)
        self._raft_last_applied.labels(node=st.id).set(st.last_applied)
        self._raft_last_log_index.labels(node=st.id).set(st.last_log_index)
        self._raft_snapshot_index.labels(node=st.id).set(st.snapshot_index)
        self._raft_elections_started.labels(node=st.id).set(rf.elections_started)
        self._raft_leader_elections.labels(node=st.id).set(rf.leader_promotions)
        self._raft_snapshots_created.labels(node=st.id).set(rf.snapshots_created)
        self._raft_snapshots_installed.labels(node=st.id).set(rf.snapshots_installed)
        self._kv_keys_total.labels(node=st.id).set(key_count)

        for rpc_name, cnt in transport.rpc_requests.items():
            self._raft_rpc_requests.labels(node=st.id, rpc=rpc_name).set(cnt)
        for rpc_name, cnt in transport.rpc_failures.items():
            self._raft_rpc_failures.labels(node=st.id, rpc=rpc_name).set(cnt)

        return generate_latest(self.registry), CONTENT_TYPE_LATEST
