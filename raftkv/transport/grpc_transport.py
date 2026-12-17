from __future__ import annotations

import asyncio
import logging
import random
from typing import Protocol

import grpc
from grpc import aio

from raftkv.proto import raft_pb2, raft_pb2_grpc
from raftkv.raft.rpc import (
    AppendEntriesArgs,
    AppendEntriesReply,
    InstallSnapshotArgs,
    InstallSnapshotReply,
    RequestVoteArgs,
    RequestVoteReply,
)
from raftkv.raft.types import CommandType, LogEntry, PeerConfig


class RPCHandler(Protocol):
    """Consensus handler receiving decoded inbound Raft RPCs."""

    async def handle_request_vote(self, args: RequestVoteArgs) -> RequestVoteReply: ...

    async def handle_append_entries(self, args: AppendEntriesArgs) -> AppendEntriesReply: ...

    async def handle_install_snapshot(
        self, args: InstallSnapshotArgs
    ) -> InstallSnapshotReply: ...


def _to_proto_command_type(cmd_type: CommandType) -> raft_pb2.CommandType:
    if cmd_type == CommandType.NOOP:
        return raft_pb2.COMMAND_TYPE_NOOP
    if cmd_type == CommandType.SET:
        return raft_pb2.COMMAND_TYPE_SET
    if cmd_type == CommandType.DELETE:
        return raft_pb2.COMMAND_TYPE_DELETE
    return raft_pb2.COMMAND_TYPE_UNSPECIFIED


def _from_proto_command_type(raw: int) -> CommandType:
    if raw == raft_pb2.COMMAND_TYPE_NOOP:
        return CommandType.NOOP
    if raw == raft_pb2.COMMAND_TYPE_SET:
        return CommandType.SET
    if raw == raft_pb2.COMMAND_TYPE_DELETE:
        return CommandType.DELETE
    return CommandType.NOOP


class _RaftServiceServicer(raft_pb2_grpc.RaftServiceServicer):
    def __init__(self, transport: GRPCTransport) -> None:
        self._transport = transport

    async def RequestVote(
        self,
        request: raft_pb2.RequestVoteRequest,
        context: aio.ServicerContext[
            raft_pb2.RequestVoteRequest, raft_pb2.RequestVoteResponse
        ],
    ) -> raft_pb2.RequestVoteResponse:
        if self._transport.is_blocked(request.candidate_id):
            await context.abort(grpc.StatusCode.UNAVAILABLE, "network partitioned")
        handler = self._transport.handler
        if handler is None:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "raft handler not registered")
        assert handler is not None
        reply = await handler.handle_request_vote(
            RequestVoteArgs(
                term=request.term,
                candidate_id=request.candidate_id,
                last_log_index=request.last_log_index,
                last_log_term=request.last_log_term,
            )
        )
        return raft_pb2.RequestVoteResponse(
            term=reply.term,
            vote_granted=reply.vote_granted,
        )

    async def AppendEntries(
        self,
        request: raft_pb2.AppendEntriesRequest,
        context: aio.ServicerContext[
            raft_pb2.AppendEntriesRequest, raft_pb2.AppendEntriesResponse
        ],
    ) -> raft_pb2.AppendEntriesResponse:
        if self._transport.is_blocked(request.leader_id):
            await context.abort(grpc.StatusCode.UNAVAILABLE, "network partitioned")
        handler = self._transport.handler
        if handler is None:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "raft handler not registered")
        assert handler is not None
        entries = [
            LogEntry(
                index=e.index,
                term=e.term,
                type=_from_proto_command_type(e.type),
                data=bytes(e.data),
            )
            for e in request.entries
        ]
        reply = await handler.handle_append_entries(
            AppendEntriesArgs(
                term=request.term,
                leader_id=request.leader_id,
                prev_log_index=request.prev_log_index,
                prev_log_term=request.prev_log_term,
                entries=entries,
                leader_commit=request.leader_commit,
            )
        )
        return raft_pb2.AppendEntriesResponse(
            term=reply.term,
            success=reply.success,
            conflict_index=reply.conflict_index,
            conflict_term=reply.conflict_term,
        )

    async def InstallSnapshot(
        self,
        request: raft_pb2.InstallSnapshotRequest,
        context: aio.ServicerContext[
            raft_pb2.InstallSnapshotRequest, raft_pb2.InstallSnapshotResponse
        ],
    ) -> raft_pb2.InstallSnapshotResponse:
        if self._transport.is_blocked(request.leader_id):
            await context.abort(grpc.StatusCode.UNAVAILABLE, "network partitioned")
        handler = self._transport.handler
        if handler is None:
            await context.abort(grpc.StatusCode.UNAVAILABLE, "raft handler not registered")
        assert handler is not None
        reply = await handler.handle_install_snapshot(
            InstallSnapshotArgs(
                term=request.term,
                leader_id=request.leader_id,
                last_included_index=request.last_included_index,
                last_included_term=request.last_included_term,
                data=bytes(request.data),
            )
        )
        return raft_pb2.InstallSnapshotResponse(term=reply.term)


DEFAULT_MAX_GRPC_MSG_BYTES = 64 * 1024 * 1024
_SNAPSHOT_HEADER_RESERVE_BYTES = 64 * 1024


class GRPCTransport:
    """Asyncio gRPC transport with pooled client channels and graceful shutdown."""

    def __init__(
        self,
        self_id: str,
        listen_addr: str,
        peers: list[PeerConfig],
        *,
        max_message_bytes: int = DEFAULT_MAX_GRPC_MSG_BYTES,
        logger: logging.Logger | None = None,
    ) -> None:
        if max_message_bytes <= _SNAPSHOT_HEADER_RESERVE_BYTES:
            raise ValueError(
                f"max_message_bytes must exceed {_SNAPSHOT_HEADER_RESERVE_BYTES}, got {max_message_bytes}"
            )
        self._self_id = self_id
        self._listen_addr = listen_addr
        self._peers: dict[str, str] = {p.id: p.raft_addr for p in peers}
        self._max_message_bytes = max_message_bytes
        self._max_snapshot_payload_bytes = max_message_bytes - _SNAPSHOT_HEADER_RESERVE_BYTES
        self._logger = logger or logging.getLogger("raftkv.transport")

        self._handler: RPCHandler | None = None
        self._channel_lock = asyncio.Lock()
        self._channels: dict[str, aio.Channel] = {}
        self._stubs: dict[str, raft_pb2_grpc.RaftServiceStub] = {}
        self._blocked: set[str] = set()
        self._drop_rate: float = 0.0
        self._max_delay: float = 0.0
        self._rng = random.Random(hash(self_id))

        self._server: aio.Server | None = None
        self._bound_addr: str = listen_addr
        self._stopped = False

        # RPC observability counters by RPC name.
        self.rpc_requests: dict[str, int] = {
            "RequestVote": 0,
            "AppendEntries": 0,
            "InstallSnapshot": 0,
        }
        self.rpc_failures: dict[str, int] = {
            "RequestVote": 0,
            "AppendEntries": 0,
            "InstallSnapshot": 0,
        }

    @property
    def handler(self) -> RPCHandler | None:
        return self._handler

    def set_handler(self, handler: RPCHandler) -> None:
        self._handler = handler

    @property
    def addr(self) -> str:
        return self._bound_addr

    @property
    def active_channel_count(self) -> int:
        return len(self._channels)

    async def start(self) -> None:
        if self._server is not None:
            return
        self._stopped = False
        listen_addr = self._listen_addr
        if listen_addr.startswith(":"):
            listen_addr = f"0.0.0.0{listen_addr}"
        options = [
            ("grpc.max_send_message_length", self._max_message_bytes),
            ("grpc.max_receive_message_length", self._max_message_bytes),
        ]
        server = aio.server(options=options)
        raft_pb2_grpc.add_RaftServiceServicer_to_server(_RaftServiceServicer(self), server)  # type: ignore[no-untyped-call]
        bound_port = server.add_insecure_port(listen_addr)
        if bound_port == 0:
            raise OSError(f"failed to bind gRPC port on {listen_addr}")

        host = listen_addr.rsplit(":", 1)[0] if ":" in listen_addr else "127.0.0.1"
        if not host or host == "0.0.0.0":
            host = "127.0.0.1"
        self._bound_addr = f"{host}:{bound_port}"
        await server.start()
        self._server = server

    async def stop(self) -> None:
        self._stopped = True
        server = self._server
        self._server = None
        if server is not None:
            await server.stop(grace=0.5)

        async with self._channel_lock:
            channels = list(self._channels.values())
            self._channels.clear()
            self._stubs.clear()

        for ch in channels:
            try:
                await ch.close()
            except Exception as exc:
                self._logger.debug("error closing gRPC channel: %s", exc)

    def set_blocked(self, peer_id: str, blocked: bool) -> None:
        if blocked:
            self._blocked.add(peer_id)
        else:
            self._blocked.discard(peer_id)

    def is_blocked(self, peer_id: str) -> bool:
        return peer_id in self._blocked

    def set_faults(self, *, drop_rate: float = 0.0, max_delay: float = 0.0) -> None:
        self._drop_rate = drop_rate
        self._max_delay = max_delay

    async def _maybe_inject_fault(self, peer_id: str) -> None:
        if self._stopped:
            raise ConnectionError("transport stopped")
        if peer_id in self._blocked:
            raise ConnectionError(f"network partitioned: peer {peer_id} unreachable")
        if self._drop_rate > 0 and self._rng.random() < self._drop_rate:
            raise ConnectionError(f"simulated packet drop to {peer_id}")
        if self._max_delay > 0:
            await asyncio.sleep(self._rng.random() * self._max_delay)

    async def _get_stub(self, peer_id: str) -> raft_pb2_grpc.RaftServiceStub:
        stub = self._stubs.get(peer_id)
        if stub is not None:
            return stub
        addr = self._peers.get(peer_id)
        if not addr:
            raise ValueError(f"unknown peer {peer_id!r}")

        async with self._channel_lock:
            if self._stopped:
                raise ConnectionError("transport stopped")
            stub = self._stubs.get(peer_id)
            if stub is not None:
                return stub
            channel = aio.insecure_channel(
                addr,
                options=[
                    ("grpc.max_send_message_length", self._max_message_bytes),
                    ("grpc.max_receive_message_length", self._max_message_bytes),
                ],
            )
            stub = raft_pb2_grpc.RaftServiceStub(channel)  # type: ignore[no-untyped-call]
            self._channels[peer_id] = channel
            self._stubs[peer_id] = stub
            return stub

    async def send_request_vote(
        self, peer_id: str, args: RequestVoteArgs, timeout: float
    ) -> RequestVoteReply:
        self.rpc_requests["RequestVote"] += 1
        try:
            await self._maybe_inject_fault(peer_id)
            stub = await self._get_stub(peer_id)
            resp = await stub.RequestVote(
                raft_pb2.RequestVoteRequest(
                    term=args.term,
                    candidate_id=args.candidate_id,
                    last_log_index=args.last_log_index,
                    last_log_term=args.last_log_term,
                ),
                timeout=timeout,
            )
            return RequestVoteReply(term=resp.term, vote_granted=resp.vote_granted)
        except Exception:
            self.rpc_failures["RequestVote"] += 1
            raise

    async def send_append_entries(
        self, peer_id: str, args: AppendEntriesArgs, timeout: float
    ) -> AppendEntriesReply:
        self.rpc_requests["AppendEntries"] += 1
        try:
            await self._maybe_inject_fault(peer_id)
            stub = await self._get_stub(peer_id)
            pb_entries = [
                raft_pb2.LogEntry(
                    index=e.index,
                    term=e.term,
                    type=_to_proto_command_type(e.type),
                    data=e.data,
                )
                for e in args.entries
            ]
            resp = await stub.AppendEntries(
                raft_pb2.AppendEntriesRequest(
                    term=args.term,
                    leader_id=args.leader_id,
                    prev_log_index=args.prev_log_index,
                    prev_log_term=args.prev_log_term,
                    entries=pb_entries,
                    leader_commit=args.leader_commit,
                ),
                timeout=timeout,
            )
            return AppendEntriesReply(
                term=resp.term,
                success=resp.success,
                conflict_index=resp.conflict_index,
                conflict_term=resp.conflict_term,
            )
        except Exception:
            self.rpc_failures["AppendEntries"] += 1
            raise

    async def send_install_snapshot(
        self, peer_id: str, args: InstallSnapshotArgs, timeout: float
    ) -> InstallSnapshotReply:
        self.rpc_requests["InstallSnapshot"] += 1
        try:
            if len(args.data) > self._max_snapshot_payload_bytes:
                raise ValueError(
                    f"snapshot payload {len(args.data)} bytes exceeds gRPC limit "
                    f"{self._max_snapshot_payload_bytes} bytes"
                )
            await self._maybe_inject_fault(peer_id)
            stub = await self._get_stub(peer_id)
            resp = await stub.InstallSnapshot(
                raft_pb2.InstallSnapshotRequest(
                    term=args.term,
                    leader_id=args.leader_id,
                    last_included_index=args.last_included_index,
                    last_included_term=args.last_included_term,
                    data=args.data,
                ),
                timeout=timeout,
            )
            return InstallSnapshotReply(term=resp.term)
        except Exception:
            self.rpc_failures["InstallSnapshot"] += 1
            raise
