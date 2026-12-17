from __future__ import annotations

from datetime import datetime

from pydantic import BaseModel, Field


class PutRequest(BaseModel):
    value: str


class PutResponse(BaseModel):
    key: str
    value: str
    index: int
    term: int
    leader_id: str


class GetResponse(BaseModel):
    key: str
    value: str


class DeleteResponse(BaseModel):
    key: str
    deleted: bool = True
    index: int
    term: int
    leader_id: str


class ListResponse(BaseModel):
    keys: list[str]
    items: dict[str, str]
    count: int


class SnapshotResponse(BaseModel):
    snapshot_index: int
    snapshot_term: int


class HealthResponse(BaseModel):
    status: str
    node_id: str
    role: str
    term: int
    leader_id: str


class ReadyResponse(BaseModel):
    ready: bool
    node_id: str
    role: str
    term: int
    leader_id: str
    reason: str | None = None


class PeerReplicationInfo(BaseModel):
    next_index: int
    match_index: int
    last_contact: datetime | None = None
    reachable: bool


class NodeInfo(BaseModel):
    id: str
    status: str
    online: bool
    term: int = 0
    leader_id: str = ""
    voted_for: str = ""
    commit_index: int = 0
    last_applied: int = 0
    last_log_index: int = 0
    snapshot_index: int = 0
    key_count: int = 0
    successful_writes: int = 0
    failed_requests: int = 0
    http_addr: str = ""
    raft_addr: str = ""
    peer_replication: dict[str, PeerReplicationInfo] = Field(default_factory=dict)


class ClusterStatusResponse(BaseModel):
    cluster_health: str
    total_nodes: int
    online_nodes: int
    quorum_size: int
    current_leader: str
    node_id: str
    role: str
    term: int
    commit_index: int
    last_applied: int
    last_log_index: int
    snapshot_index: int
    total_keys: int
    successful_writes: int
    failed_requests: int
    nodes: list[NodeInfo]


class ClusterLeaderResponse(BaseModel):
    leader_id: str
    http_addr: str
    raft_addr: str
    term: int


class ClusterNodesResponse(BaseModel):
    total_nodes: int
    nodes: list[NodeInfo]


class ErrorResponse(BaseModel):
    error: str
    key: str | None = None
    leader_id: str | None = None
    detail: str | None = None
