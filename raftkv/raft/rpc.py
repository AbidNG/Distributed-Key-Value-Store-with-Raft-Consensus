from __future__ import annotations

from dataclasses import dataclass, field
from typing import Protocol

from .types import LogEntry


@dataclass(slots=True)
class RequestVoteArgs:
    term: int
    candidate_id: str
    last_log_index: int
    last_log_term: int


@dataclass(slots=True)
class RequestVoteReply:
    term: int
    vote_granted: bool


@dataclass(slots=True)
class AppendEntriesArgs:
    term: int
    leader_id: str
    prev_log_index: int
    prev_log_term: int
    entries: list[LogEntry] = field(default_factory=list)
    leader_commit: int = 0


@dataclass(slots=True)
class AppendEntriesReply:
    term: int
    success: bool
    conflict_index: int = 0
    conflict_term: int = 0


@dataclass(slots=True)
class InstallSnapshotArgs:
    term: int
    leader_id: str
    last_included_index: int
    last_included_term: int
    data: bytes = b""


@dataclass(slots=True)
class InstallSnapshotReply:
    term: int


class Transport(Protocol):
    """Async RPC transport between Raft cluster peers."""

    async def send_request_vote(
        self, peer_id: str, args: RequestVoteArgs, timeout: float
    ) -> RequestVoteReply: ...

    async def send_append_entries(
        self, peer_id: str, args: AppendEntriesArgs, timeout: float
    ) -> AppendEntriesReply: ...

    async def send_install_snapshot(
        self, peer_id: str, args: InstallSnapshotArgs, timeout: float
    ) -> InstallSnapshotReply: ...
