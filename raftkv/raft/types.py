from __future__ import annotations

import logging
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import datetime
from enum import IntEnum


class RaftError(Exception):
    """Base exception for Raft consensus errors."""


class NotLeaderError(RaftError):
    """Raised when an operation requires the Raft leader."""


class ShutdownError(RaftError):
    """Raised when the Raft node is shut down."""


class LeadershipLostError(RaftError):
    """Raised when leadership changes before a proposal commits."""


class RaftTimeoutError(RaftError):
    """Raised when a consensus operation times out."""


class StateMachineApplyError(RaftError):
    """Raised when the KV state machine encounters an unrecoverable storage apply failure."""


class Role(IntEnum):
    FOLLOWER = 0
    CANDIDATE = 1
    LEADER = 2

    @property
    def label(self) -> str:
        if self == Role.FOLLOWER:
            return "Follower"
        if self == Role.CANDIDATE:
            return "Candidate"
        if self == Role.LEADER:
            return "Leader"
        return "Unknown"


class CommandType(IntEnum):
    NOOP = 1
    SET = 2
    DELETE = 3

    @property
    def label(self) -> str:
        if self == CommandType.NOOP:
            return "NOOP"
        if self == CommandType.SET:
            return "SET"
        if self == CommandType.DELETE:
            return "DELETE"
        return "UNKNOWN"


@dataclass(slots=True)
class HardState:
    current_term: int = 0
    voted_for: str = ""


@dataclass(slots=True)
class LogEntry:
    index: int
    term: int
    type: CommandType
    data: bytes = b""


@dataclass(slots=True)
class Snapshot:
    last_included_index: int = 0
    last_included_term: int = 0
    data: bytes = b""


@dataclass(slots=True)
class ApplyMsg:
    command_valid: bool = False
    command: LogEntry | None = None
    snapshot_valid: bool = False
    snapshot: Snapshot | None = None


@dataclass(slots=True)
class PeerConfig:
    id: str
    raft_addr: str
    http_addr: str


@dataclass(slots=True)
class Config:
    self: PeerConfig
    peers: list[PeerConfig] = field(default_factory=list)
    election_timeout_min: float = 0.300
    election_timeout_max: float = 0.600
    heartbeat_interval: float = 0.100
    rpc_timeout: float = 0.150
    snapshot_threshold: int = 500
    max_snapshot_bytes: int = 63 * 1024 * 1024
    logger: logging.Logger | None = None
    seed: int | None = None
    clock: Callable[[], float] | None = None

    def normalized(self) -> Config:
        min_t = self.election_timeout_min if self.election_timeout_min > 0 else 0.300
        max_t = self.election_timeout_max if self.election_timeout_max > min_t else min_t * 2
        hb = self.heartbeat_interval if self.heartbeat_interval > 0 else 0.100
        rpc_t = self.rpc_timeout if self.rpc_timeout > 0 else 0.150
        logger = self.logger or logging.getLogger("raftkv.raft")
        clock = self.clock or time.monotonic
        return Config(
            self=self.self,
            peers=list(self.peers),
            election_timeout_min=min_t,
            election_timeout_max=max_t,
            heartbeat_interval=hb,
            rpc_timeout=rpc_t,
            snapshot_threshold=self.snapshot_threshold,
            max_snapshot_bytes=self.max_snapshot_bytes,
            logger=logger,
            seed=self.seed,
            clock=clock,
        )


@dataclass(slots=True)
class PeerReplication:
    next_index: int = 0
    match_index: int = 0
    last_contact: datetime | None = None
    reachable: bool = False


@dataclass(slots=True)
class Status:
    id: str
    role: str
    term: int
    leader_id: str
    voted_for: str
    commit_index: int
    last_applied: int
    last_log_index: int
    last_log_term: int
    snapshot_index: int
    snapshot_term: int
    peers: dict[str, PeerReplication] = field(default_factory=dict)
