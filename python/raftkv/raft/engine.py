from __future__ import annotations

import asyncio
import logging
import random
from collections.abc import Coroutine
from datetime import UTC, datetime
from typing import Any

from .rpc import (
    AppendEntriesArgs,
    AppendEntriesReply,
    InstallSnapshotArgs,
    InstallSnapshotReply,
    RequestVoteArgs,
    RequestVoteReply,
    Transport,
)
from .storage import Storage
from .types import (
    ApplyMsg,
    CommandType,
    Config,
    HardState,
    LeadershipLostError,
    LogEntry,
    NotLeaderError,
    PeerReplication,
    RaftTimeoutError,
    Role,
    ShutdownError,
    Snapshot,
    Status,
)


class Raft:
    """Asyncio Raft consensus engine implementing leader election, log replication,
    current-term commitment (§5.4.2), ReadIndex linearizable reads (§6.4),
    and snapshots/log compaction (Figure 13).
    """

    def __init__(
        self,
        cfg: Config,
        store: Storage,
        transport: Transport,
        apply_ch: asyncio.Queue[ApplyMsg],
        *,
        hard_state: HardState,
        snapshot: Snapshot,
        logs: list[LogEntry],
    ) -> None:
        self._cfg = cfg.normalized()
        self._store = store
        self._transport = transport
        self._apply_ch = apply_ch
        self._logger: logging.Logger = self._cfg.logger or logging.getLogger("raftkv.raft")
        self._clock = self._cfg.clock
        assert self._clock is not None

        self._lock = asyncio.Lock()

        # Persistent state (mirrored synchronously in Storage before ack/dispatch).
        self._current_term = hard_state.current_term
        self._voted_for = hard_state.voted_for

        in_mem_log: list[LogEntry] = [
            LogEntry(
                index=snapshot.last_included_index,
                term=snapshot.last_included_term,
                type=CommandType.NOOP,
            )
        ]
        for entry in logs:
            if entry.index > snapshot.last_included_index:
                in_mem_log.append(entry)
        self._log = in_mem_log

        self._snapshot_index = snapshot.last_included_index
        self._snapshot_term = snapshot.last_included_term

        # Volatile state on all servers.
        self._commit_index = snapshot.last_included_index
        self._last_applied = snapshot.last_included_index
        self._state = Role.FOLLOWER
        self._leader_id = ""

        # Volatile state on leaders.
        self._next_index: dict[str, int] = {}
        self._match_index: dict[str, int] = {}
        self._peer_contact: dict[str, datetime] = {}
        self._peer_reachable: dict[str, bool] = {}

        seed = (
            self._cfg.seed
            if self._cfg.seed is not None
            else (hash(self._cfg.self.id) ^ int(self._clock() * 1_000_000))
        )
        self._rng = random.Random(seed)
        self._election_deadline = 0.0
        self._reset_election_timer_locked()

        self._waiters: dict[int, tuple[int, asyncio.Future[None]]] = {}
        self._pending_snapshot: Snapshot | None = None

        self._apply_event = asyncio.Event()
        self._replicate_event = asyncio.Event()
        self._stop_event = asyncio.Event()
        self._stopped = False
        self._started = False

        self._loop_tasks: list[asyncio.Task[None]] = []
        self._rpc_tasks: set[asyncio.Task[Any]] = set()
        self._peer_rep_locks: dict[str, asyncio.Lock] = {
            p.id: asyncio.Lock() for p in self._cfg.peers
        }
        self._peer_rep_pending: dict[str, bool] = {
            p.id: False for p in self._cfg.peers
        }

        # Observability counters (monotonically increasing).
        self.elections_started: int = 0
        self.leader_promotions: int = 0
        self.snapshots_created: int = 0
        self.snapshots_installed: int = 0

    @classmethod
    async def create(
        cls,
        cfg: Config,
        store: Storage,
        transport: Transport,
        apply_ch: asyncio.Queue[ApplyMsg],
    ) -> Raft:
        """Load persisted HardState, Snapshot, and Logs from Storage and build a Raft node."""
        if not cfg.self.id:
            raise ValueError("raft: self ID must not be empty")
        seen = {cfg.self.id}
        for p in cfg.peers:
            if not p.id:
                raise ValueError("raft: peer ID must not be empty")
            if p.id in seen:
                raise ValueError(f"raft: duplicate node ID {p.id!r}")
            seen.add(p.id)

        hs = await store.load_hard_state()
        snap = await store.load_snapshot()
        logs = await store.load_logs()
        return cls(
            cfg,
            store,
            transport,
            apply_ch,
            hard_state=hs,
            snapshot=snap,
            logs=logs,
        )

    def start(self) -> None:
        """Start background election, replication, and apply loops."""
        if self._started or self._stopped:
            return
        self._started = True
        self._loop_tasks = [
            asyncio.create_task(self._election_loop(), name=f"raft-{self._cfg.self.id}-election"),
            asyncio.create_task(
                self._replication_loop(), name=f"raft-{self._cfg.self.id}-replication"
            ),
            asyncio.create_task(self._apply_loop(), name=f"raft-{self._cfg.self.id}-apply"),
        ]

    async def stop(self) -> None:
        """Gracefully stop background loops, cancel in-flight RPC tasks, and fail waiters."""
        async with self._lock:
            if self._stopped:
                return
            self._stopped = True
            self._fail_all_waiters_locked(ShutdownError("raft node is shut down"))
            self._stop_event.set()
            self._apply_event.set()
            self._replicate_event.set()

        tasks: list[asyncio.Task[Any]] = [*self._loop_tasks, *list(self._rpc_tasks)]
        for t in tasks:
            if not t.done():
                t.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        self._loop_tasks.clear()
        self._rpc_tasks.clear()

    async def status(self) -> Status:
        """Return a consistent point-in-time snapshot of the node's Raft state."""
        async with self._lock:
            peers = {
                p.id: PeerReplication(
                    next_index=self._next_index.get(p.id, 0),
                    match_index=self._match_index.get(p.id, 0),
                    last_contact=self._peer_contact.get(p.id),
                    reachable=self._peer_reachable.get(p.id, False),
                )
                for p in self._cfg.peers
            }
            return Status(
                id=self._cfg.self.id,
                role=self._state.label,
                term=self._current_term,
                leader_id=self._leader_id,
                voted_for=self._voted_for,
                commit_index=self._commit_index,
                last_applied=self._last_applied,
                last_log_index=self._last_log_index_locked(),
                last_log_term=self._last_log_term_locked(),
                snapshot_index=self._snapshot_index,
                snapshot_term=self._snapshot_term,
                peers=peers,
            )

    async def is_leader(self) -> tuple[bool, int, str]:
        """Return (is_leader, current_term, leader_id)."""
        async with self._lock:
            return (
                self._state == Role.LEADER and not self._stopped,
                self._current_term,
                self._leader_id,
            )

    async def propose(
        self, cmd_type: CommandType, data: bytes, *, timeout: float | None = None
    ) -> tuple[int, int]:
        """Append a command on the leader and wait until majority-committed & applied."""
        loop = asyncio.get_running_loop()
        async with self._lock:
            if self._stopped:
                raise ShutdownError("raft node is shut down")
            if self._state != Role.LEADER:
                raise NotLeaderError("node is not the raft leader")

            entry = LogEntry(
                index=self._last_log_index_locked() + 1,
                term=self._current_term,
                type=cmd_type,
                data=bytes(data),
            )
            write_task = asyncio.create_task(self._store.append_logs([entry]))
            try:
                await asyncio.shield(write_task)
            except asyncio.CancelledError:
                try:
                    await write_task
                    self._log.append(entry)
                except Exception:
                    pass
                raise
            self._log.append(entry)

            fut: asyncio.Future[None] = loop.create_future()
            self._waiters[entry.index] = (entry.term, fut)

            if not self._cfg.peers:
                self._advance_commit_index_locked()
            else:
                self._trigger_replication()

        try:
            if timeout is not None:
                await asyncio.wait_for(fut, timeout=timeout)
            else:
                await fut
            return entry.index, entry.term
        except TimeoutError as exc:
            async with self._lock:
                existing = self._waiters.get(entry.index)
                if existing is not None and existing[0] == entry.term:
                    del self._waiters[entry.index]
            raise RaftTimeoutError("proposal timed out") from exc
        except asyncio.CancelledError:
            async with self._lock:
                existing = self._waiters.get(entry.index)
                if existing is not None and existing[0] == entry.term:
                    del self._waiters[entry.index]
            raise

    async def verify_leadership(self, *, timeout: float | None = None) -> None:
        """Confirm active quorum leadership in the current term."""
        await self.read_index(timeout=timeout)

    async def read_index(self, *, timeout: float | None = None) -> int:
        """Confirm current-term commit and quorum heartbeats, returning linearizable commit index."""
        effective_timeout = timeout if timeout is not None else self._cfg.rpc_timeout * 4
        deadline = self._clock_now() + effective_timeout

        async with self._lock:
            if self._stopped:
                raise ShutdownError("raft node is shut down")
            if self._state != Role.LEADER:
                raise NotLeaderError("node is not the raft leader")
            saved_term = self._current_term
            peers = list(self._cfg.peers)

        await self._wait_for_current_term_commit(saved_term, deadline)

        async with self._lock:
            if self._stopped:
                raise ShutdownError("raft node is shut down")
            if self._state != Role.LEADER or self._current_term != saved_term:
                raise LeadershipLostError("leadership lost before ReadIndex")
            read_idx = self._commit_index

        if not peers:
            return read_idx

        majority = (len(peers) + 1) // 2 + 1
        acks: asyncio.Queue[bool] = asyncio.Queue()

        async def probe_peer(peer_id: str) -> None:
            async with self._lock:
                if self._stopped or self._state != Role.LEADER or self._current_term != saved_term:
                    await acks.put(False)
                    return
                next_idx = self._next_index.get(peer_id, 1)
                prev_idx = max(0, next_idx - 1)
                if prev_idx < self._snapshot_index:
                    prev_idx = self._snapshot_index
                last_idx = self._last_log_index_locked()
                if prev_idx > last_idx:
                    prev_idx = last_idx
                args = AppendEntriesArgs(
                    term=saved_term,
                    leader_id=self._cfg.self.id,
                    prev_log_index=prev_idx,
                    prev_log_term=self._entry_term_locked(prev_idx),
                    entries=[],
                    leader_commit=self._commit_index,
                )

            rem = max(0.01, min(self._cfg.rpc_timeout, deadline - self._clock_now()))
            try:
                reply = await self._transport.send_append_entries(peer_id, args, rem)
            except Exception:
                async with self._lock:
                    self._peer_reachable[peer_id] = False
                await acks.put(False)
                return

            async with self._lock:
                self._peer_contact[peer_id] = datetime.now(UTC)
                self._peer_reachable[peer_id] = True
                if reply.term > self._current_term:
                    try:
                        await self._become_follower_locked(reply.term, "")
                    except Exception as exc:
                        self._logger.error("failed to persist higher term: %s", exc)
                    await acks.put(False)
                    return
                still_leader = (
                    not self._stopped
                    and self._state == Role.LEADER
                    and self._current_term == saved_term
                )
            await acks.put(still_leader)

        probe_tasks = [self._spawn(probe_peer(p.id)) for p in peers]
        granted = 1  # self
        responses = 0
        try:
            while responses < len(peers):
                if self._stopped:
                    raise ShutdownError("raft node is shut down")
                rem = deadline - self._clock_now()
                if rem <= 0:
                    raise RaftTimeoutError("ReadIndex timed out")
                try:
                    ok = await asyncio.wait_for(acks.get(), timeout=rem)
                except TimeoutError as exc:
                    raise RaftTimeoutError("ReadIndex timed out") from exc
                responses += 1
                if ok:
                    granted += 1
                    if granted >= majority:
                        async with self._lock:
                            if self._stopped:
                                raise ShutdownError("raft node is shut down")
                            if self._state != Role.LEADER or self._current_term != saved_term:
                                raise LeadershipLostError("leadership lost during ReadIndex")
                        return read_idx
            raise LeadershipLostError("failed to confirm quorum leadership")
        finally:
            for t in probe_tasks:
                if not t.done():
                    t.cancel()

    async def _wait_for_current_term_commit(self, saved_term: int, deadline: float) -> None:
        triggered = False
        while True:
            async with self._lock:
                if self._stopped:
                    raise ShutdownError("raft node is shut down")
                if self._state != Role.LEADER or self._current_term != saved_term:
                    raise LeadershipLostError("leadership lost waiting for term commit")
                if (
                    self._commit_index > 0
                    and self._entry_term_locked(self._commit_index) == saved_term
                    and self._last_applied >= self._commit_index
                ):
                    return
                if not triggered:
                    self._trigger_replication()
                    triggered = True
            if self._clock_now() >= deadline:
                raise RaftTimeoutError("timed out waiting for current-term commit")
            await asyncio.sleep(0.01)

    async def snapshot(self, index: int, data: bytes) -> None:
        """Compact the Raft log up through ``index`` with the serialized state machine snapshot."""
        if self._cfg.max_snapshot_bytes > 0 and len(data) > self._cfg.max_snapshot_bytes:
            raise ValueError(
                f"snapshot size {len(data)} bytes exceeds max_snapshot_bytes {self._cfg.max_snapshot_bytes}"
            )
        async with self._lock:
            if (
                index <= self._snapshot_index
                or index > self._commit_index
                or index > self._last_applied
                or index > self._last_log_index_locked()
            ):
                return

            term = self._entry_term_locked(index)
            snap = Snapshot(
                last_included_index=index,
                last_included_term=term,
                data=bytes(data),
            )
            await self._store.save_snapshot(snap)

            offset = index - self._snapshot_index
            suffix = [LogEntry(index=index, term=term, type=CommandType.NOOP)]
            suffix.extend(self._log[offset + 1 :])
            self._log = suffix
            self._snapshot_index = index
            self._snapshot_term = term
            self.snapshots_created += 1
            self._logger.info(
                "compacted log snapshot_index=%d snapshot_term=%d remaining_log=%d",
                index,
                term,
                len(self._log) - 1,
            )

    async def handle_request_vote(self, args: RequestVoteArgs) -> RequestVoteReply:
        """Process an incoming RequestVote RPC (Raft Figure 2)."""
        async with self._lock:
            if self._stopped:
                return RequestVoteReply(term=self._current_term, vote_granted=False)

            if args.term < self._current_term:
                return RequestVoteReply(term=self._current_term, vote_granted=False)

            if args.term > self._current_term:
                try:
                    await self._become_follower_locked(args.term, "")
                except Exception as exc:
                    self._logger.error("failed to persist higher term on RequestVote: %s", exc)
                    return RequestVoteReply(term=self._current_term, vote_granted=False)

            last_idx = self._last_log_index_locked()
            last_term = self._last_log_term_locked()
            up_to_date = args.last_log_term > last_term or (
                args.last_log_term == last_term and args.last_log_index >= last_idx
            )

            if self._voted_for in ("", args.candidate_id) and up_to_date:
                if self._voted_for != args.candidate_id:
                    try:
                        await self._store.save_hard_state(
                            HardState(
                                current_term=self._current_term,
                                voted_for=args.candidate_id,
                            )
                        )
                    except Exception as exc:
                        self._logger.error("failed to persist vote: %s", exc)
                        return RequestVoteReply(term=self._current_term, vote_granted=False)
                    self._voted_for = args.candidate_id
                self._reset_election_timer_locked()
                return RequestVoteReply(term=self._current_term, vote_granted=True)

            return RequestVoteReply(term=self._current_term, vote_granted=False)

    async def handle_append_entries(self, args: AppendEntriesArgs) -> AppendEntriesReply:
        """Process an incoming AppendEntries RPC (heartbeat or log replication)."""
        async with self._lock:
            if self._stopped:
                return AppendEntriesReply(term=self._current_term, success=False)

            if args.term < self._current_term:
                return AppendEntriesReply(term=self._current_term, success=False)

            if args.term > self._current_term or self._state != Role.FOLLOWER:
                try:
                    await self._become_follower_locked(args.term, args.leader_id)
                except Exception as exc:
                    self._logger.error("failed to persist higher term on AppendEntries: %s", exc)
                    return AppendEntriesReply(term=self._current_term, success=False)
            else:
                self._leader_id = args.leader_id

            self._reset_election_timer_locked()

            last_idx = self._last_log_index_locked()
            entries = list(args.entries)
            prev_index = args.prev_log_index
            prev_term = args.prev_log_term

            # Advance past entries already covered by our local snapshot.
            if prev_index < self._snapshot_index:
                diff = self._snapshot_index - prev_index
                if len(entries) <= diff:
                    return AppendEntriesReply(term=self._current_term, success=True)
                entries = entries[diff:]
                prev_index = self._snapshot_index
                prev_term = self._snapshot_term

            # Log consistency check.
            if prev_index > last_idx:
                return AppendEntriesReply(
                    term=self._current_term,
                    success=False,
                    conflict_index=last_idx + 1,
                    conflict_term=0,
                )

            if self._entry_term_locked(prev_index) != prev_term:
                conflict_term = self._entry_term_locked(prev_index)
                conflict_idx = prev_index
                while (
                    conflict_idx > self._snapshot_index + 1
                    and self._entry_term_locked(conflict_idx - 1) == conflict_term
                ):
                    conflict_idx -= 1
                return AppendEntriesReply(
                    term=self._current_term,
                    success=False,
                    conflict_index=conflict_idx,
                    conflict_term=conflict_term,
                )

            # Append new entries, truncating any conflicting suffix first.
            for i, entry in enumerate(entries):
                idx = prev_index + 1 + i
                if idx <= self._last_log_index_locked():
                    if self._entry_term_locked(idx) != entry.term:
                        remaining = entries[i:]
                        try:
                            await self._store.truncate_suffix(idx)
                            await self._store.append_logs(remaining)
                        except Exception as exc:
                            self._logger.error(
                                "failed to truncate/append log at %d: %s", idx, exc
                            )
                            return AppendEntriesReply(term=self._current_term, success=False)
                        self._log = self._log[: idx - self._snapshot_index]
                        self._log.extend(remaining)
                        break
                else:
                    remaining = entries[i:]
                    try:
                        await self._store.append_logs(remaining)
                    except Exception as exc:
                        self._logger.error("failed to append log entries: %s", exc)
                        return AppendEntriesReply(term=self._current_term, success=False)
                    self._log.extend(remaining)
                    break

            if args.leader_commit > self._commit_index:
                # Figure 2 AppendEntries Rule 5: clamp to index of last new entry.
                last_new_entry = prev_index + len(entries)
                new_commit = min(args.leader_commit, last_new_entry)
                if new_commit > self._commit_index:
                    self._commit_index = new_commit
                    self._signal_apply()

            return AppendEntriesReply(term=self._current_term, success=True)

    async def handle_install_snapshot(
        self, args: InstallSnapshotArgs
    ) -> InstallSnapshotReply:
        """Process an incoming InstallSnapshot RPC from the leader."""
        async with self._lock:
            if self._stopped:
                return InstallSnapshotReply(term=self._current_term)

            if args.term < self._current_term:
                return InstallSnapshotReply(term=self._current_term)

            if args.term > self._current_term or self._state != Role.FOLLOWER:
                try:
                    await self._become_follower_locked(args.term, args.leader_id)
                except Exception as exc:
                    self._logger.error("failed to persist term on InstallSnapshot: %s", exc)
                    return InstallSnapshotReply(term=self._current_term)
            else:
                self._leader_id = args.leader_id

            self._reset_election_timer_locked()

            if (
                args.last_included_index <= self._snapshot_index
                or args.last_included_index <= self._commit_index
            ):
                return InstallSnapshotReply(term=self._current_term)

            snap = Snapshot(
                last_included_index=args.last_included_index,
                last_included_term=args.last_included_term,
                data=bytes(args.data),
            )
            try:
                await self._store.save_snapshot(snap)
            except Exception as exc:
                self._logger.error("failed to persist installed snapshot: %s", exc)
                return InstallSnapshotReply(term=self._current_term)

            if (
                args.last_included_index <= self._last_log_index_locked()
                and self._entry_term_locked(args.last_included_index) == args.last_included_term
            ):
                offset = args.last_included_index - self._snapshot_index
                suffix = [
                    LogEntry(
                        index=snap.last_included_index,
                        term=snap.last_included_term,
                        type=CommandType.NOOP,
                    )
                ]
                suffix.extend(self._log[offset + 1 :])
                self._log = suffix
            else:
                self._log = [
                    LogEntry(
                        index=snap.last_included_index,
                        term=snap.last_included_term,
                        type=CommandType.NOOP,
                    )
                ]

            self._snapshot_index = snap.last_included_index
            self._snapshot_term = snap.last_included_term
            self._commit_index = snap.last_included_index
            self._pending_snapshot = snap
            self.snapshots_installed += 1
            self._signal_apply()

            return InstallSnapshotReply(term=self._current_term)

    async def maybe_start_election(self) -> None:
        """Check election deadline once (useful for deterministic clock tests)."""
        async with self._lock:
            if (
                not self._stopped
                and self._state != Role.LEADER
                and self._clock_now() >= self._election_deadline
            ):
                await self._start_election_locked()

    async def _election_loop(self) -> None:
        try:
            while not self._stopped:
                await self.maybe_start_election()
                try:
                    await asyncio.wait_for(self._stop_event.wait(), timeout=0.015)
                    return
                except TimeoutError:
                    continue
        except asyncio.CancelledError:
            return

    async def _start_election_locked(self) -> None:
        new_term = self._current_term + 1
        try:
            await self._store.save_hard_state(
                HardState(current_term=new_term, voted_for=self._cfg.self.id)
            )
        except Exception as exc:
            self._logger.error("failed to persist election hard state: %s", exc)
            return

        self._state = Role.CANDIDATE
        self._current_term = new_term
        self._voted_for = self._cfg.self.id
        self._leader_id = ""
        self.elections_started += 1
        self._reset_election_timer_locked()

        saved_term = self._current_term
        last_idx = self._last_log_index_locked()
        last_term = self._last_log_term_locked()
        peers = list(self._cfg.peers)

        self._logger.info(
            "starting election term=%d last_log_index=%d last_log_term=%d",
            saved_term,
            last_idx,
            last_term,
        )

        if not peers:
            await self._become_leader_locked()
            return

        majority = (len(peers) + 1) // 2 + 1
        votes = 1

        async def request_vote_from(peer_id: str) -> None:
            nonlocal votes
            args = RequestVoteArgs(
                term=saved_term,
                candidate_id=self._cfg.self.id,
                last_log_index=last_idx,
                last_log_term=last_term,
            )
            try:
                reply = await self._transport.send_request_vote(
                    peer_id, args, self._cfg.rpc_timeout
                )
            except Exception:
                async with self._lock:
                    self._peer_reachable[peer_id] = False
                return

            async with self._lock:
                self._peer_contact[peer_id] = datetime.now(UTC)
                self._peer_reachable[peer_id] = True

                if (
                    self._stopped
                    or self._state != Role.CANDIDATE
                    or self._current_term != saved_term
                ):
                    return

                if reply.term > self._current_term:
                    try:
                        await self._become_follower_locked(reply.term, "")
                    except Exception as exc:
                        self._logger.error("failed to persist higher term: %s", exc)
                    return

                if reply.vote_granted:
                    votes += 1
                    if votes >= majority and self._state == Role.CANDIDATE:
                        await self._become_leader_locked()

        for p in peers:
            self._spawn(request_vote_from(p.id))

    async def _become_follower_locked(self, term: int, leader_id: str) -> None:
        was_leader = self._state == Role.LEADER
        term_changed = term > self._current_term

        if term_changed:
            await self._store.save_hard_state(HardState(current_term=term, voted_for=""))
            self._current_term = term
            self._voted_for = ""

        self._state = Role.FOLLOWER
        self._leader_id = leader_id
        if was_leader:
            self._fail_all_waiters_locked(LeadershipLostError("leadership lost before commit"))
            self._logger.info("stepped down term=%d new_leader=%s", self._current_term, leader_id)

    async def _become_leader_locked(self) -> None:
        noop = LogEntry(
            index=self._last_log_index_locked() + 1,
            term=self._current_term,
            type=CommandType.NOOP,
        )
        try:
            await self._store.append_logs([noop])
        except Exception as exc:
            self._logger.error("failed to persist leader no-op entry: %s", exc)
            self._state = Role.FOLLOWER
            self._leader_id = ""
            return

        self._state = Role.LEADER
        self._leader_id = self._cfg.self.id
        self.leader_promotions += 1
        next_idx = noop.index + 1
        for p in self._cfg.peers:
            self._next_index[p.id] = next_idx
            self._match_index[p.id] = 0
        self._log.append(noop)

        if not self._cfg.peers:
            self._advance_commit_index_locked()

        self._logger.info(
            "became leader term=%d last_log_index=%d",
            self._current_term,
            self._last_log_index_locked(),
        )
        self._trigger_replication()

    async def _replication_loop(self) -> None:
        try:
            while not self._stopped:
                self._replicate_event.clear()
                await self.broadcast_append_entries()
                try:
                    await asyncio.wait_for(
                        self._replicate_event.wait(), timeout=self._cfg.heartbeat_interval
                    )
                except TimeoutError:
                    continue
        except asyncio.CancelledError:
            return

    async def broadcast_append_entries(self) -> None:
        """Send AppendEntries/InstallSnapshot to all peers if currently leader,
        serializing in-flight replication per peer and coalescing pending triggers.
        """
        async with self._lock:
            if self._stopped or self._state != Role.LEADER:
                return
            saved_term = self._current_term
            peers = list(self._cfg.peers)

        for p in peers:
            lock = self._peer_rep_locks[p.id]
            if lock.locked():
                self._peer_rep_pending[p.id] = True
                continue
            self._spawn(self._replicate_to_peer_serialized(p.id, saved_term))

    async def _replicate_to_peer_serialized(self, peer_id: str, saved_term: int) -> None:
        lock = self._peer_rep_locks[peer_id]
        async with lock:
            while not self._stopped:
                self._peer_rep_pending[peer_id] = False
                async with self._lock:
                    if (
                        self._stopped
                        or self._state != Role.LEADER
                        or self._current_term != saved_term
                    ):
                        return
                await self._replicate_to_peer(peer_id, saved_term)
                if not self._peer_rep_pending.get(peer_id, False):
                    return

    async def _replicate_to_peer(self, peer_id: str, saved_term: int) -> None:
        async with self._lock:
            if self._stopped or self._state != Role.LEADER or self._current_term != saved_term:
                return

            next_idx = self._next_index.get(peer_id, 1)
            if next_idx <= self._snapshot_index:
                try:
                    snap = await self._store.load_snapshot()
                except Exception as exc:
                    self._logger.error("failed to load snapshot for %s: %s", peer_id, exc)
                    return
                snap_args = InstallSnapshotArgs(
                    term=saved_term,
                    leader_id=self._cfg.self.id,
                    last_included_index=snap.last_included_index,
                    last_included_term=snap.last_included_term,
                    data=snap.data,
                )
                is_snapshot = True
            else:
                prev_idx = next_idx - 1
                prev_term = self._entry_term_locked(prev_idx)
                entries_to_send = self._entries_from_locked(next_idx)
                ae_args = AppendEntriesArgs(
                    term=saved_term,
                    leader_id=self._cfg.self.id,
                    prev_log_index=prev_idx,
                    prev_log_term=prev_term,
                    entries=entries_to_send,
                    leader_commit=self._commit_index,
                )
                is_snapshot = False

        if is_snapshot:
            try:
                snap_reply = await self._transport.send_install_snapshot(
                    peer_id, snap_args, self._cfg.rpc_timeout * 4
                )
            except Exception:
                async with self._lock:
                    self._peer_reachable[peer_id] = False
                return

            async with self._lock:
                self._peer_contact[peer_id] = datetime.now(UTC)
                self._peer_reachable[peer_id] = True
                if snap_reply.term > self._current_term:
                    try:
                        await self._become_follower_locked(snap_reply.term, "")
                    except Exception as exc:
                        self._logger.error("failed to persist higher term: %s", exc)
                    return
                if self._stopped or self._state != Role.LEADER or self._current_term != saved_term:
                    return
                if snap_args.last_included_index > self._match_index.get(peer_id, 0):
                    self._match_index[peer_id] = snap_args.last_included_index
                if snap_args.last_included_index + 1 > self._next_index.get(peer_id, 1):
                    self._next_index[peer_id] = snap_args.last_included_index + 1
                self._advance_commit_index_locked()
            return

        try:
            reply = await self._transport.send_append_entries(
                peer_id, ae_args, self._cfg.rpc_timeout
            )
        except Exception:
            async with self._lock:
                self._peer_reachable[peer_id] = False
            return

        async with self._lock:
            self._peer_contact[peer_id] = datetime.now(UTC)
            self._peer_reachable[peer_id] = True

            if reply.term > self._current_term:
                try:
                    await self._become_follower_locked(reply.term, "")
                except Exception as exc:
                    self._logger.error("failed to persist higher term: %s", exc)
                return

            if self._stopped or self._state != Role.LEADER or self._current_term != saved_term:
                return

            if reply.success:
                sent_last = ae_args.prev_log_index + len(ae_args.entries)
                if sent_last > self._match_index.get(peer_id, 0):
                    self._match_index[peer_id] = sent_last
                if sent_last + 1 > self._next_index.get(peer_id, 1):
                    self._next_index[peer_id] = sent_last + 1
                self._advance_commit_index_locked()
                return

            # Ignore stale rejections for log positions already confirmed replicated.
            current_match = self._match_index.get(peer_id, 0)
            if ae_args.prev_log_index < current_match:
                return

            if reply.conflict_term == 0:
                if reply.conflict_index > 0:
                    self._next_index[peer_id] = reply.conflict_index
            else:
                last_with_term = 0
                for i in range(len(self._log) - 1, 0, -1):
                    if self._log[i].term == reply.conflict_term:
                        last_with_term = self._log[i].index
                        break
                    if self._log[i].term < reply.conflict_term:
                        break
                if last_with_term > 0:
                    self._next_index[peer_id] = last_with_term + 1
                elif reply.conflict_index > 0:
                    self._next_index[peer_id] = reply.conflict_index

            if self._next_index[peer_id] <= current_match:
                self._next_index[peer_id] = current_match + 1
            if self._next_index[peer_id] < 1:
                self._next_index[peer_id] = 1

    def _advance_commit_index_locked(self) -> None:
        majority = (len(self._cfg.peers) + 1) // 2 + 1
        last_idx = self._last_log_index_locked()
        for n in range(last_idx, self._commit_index, -1):
            # Raft §5.4.2: leader only commits entries from its current term directly.
            if self._entry_term_locked(n) != self._current_term:
                continue
            count = 1
            for p in self._cfg.peers:
                if self._match_index.get(p.id, 0) >= n:
                    count += 1
            if count >= majority:
                self._commit_index = n
                self._signal_apply()
                break

    async def _apply_loop(self) -> None:
        try:
            while not self._stopped:
                async with self._lock:
                    if (
                        not self._stopped
                        and self._pending_snapshot is None
                        and self._last_applied >= self._commit_index
                    ):
                        self._apply_event.clear()
                        need_wait = True
                    else:
                        need_wait = False

                if need_wait:
                    await self._apply_event.wait()
                    continue

                async with self._lock:
                    if self._stopped:
                        return
                    if self._pending_snapshot is not None:
                        snap = self._pending_snapshot
                        self._pending_snapshot = None
                        to_apply: list[LogEntry] = []
                    else:
                        snap = None
                        start = max(self._last_applied + 1, self._snapshot_index + 1)
                        to_apply = []
                        for idx in range(start, self._commit_index + 1):
                            offset = idx - self._snapshot_index
                            if 1 <= offset < len(self._log):
                                to_apply.append(self._log[offset])

                if snap is not None:
                    await self._apply_ch.put(ApplyMsg(snapshot_valid=True, snapshot=snap))
                    async with self._lock:
                        if snap.last_included_index > self._last_applied:
                            self._last_applied = snap.last_included_index
                    continue

                for entry in to_apply:
                    await self._apply_ch.put(ApplyMsg(command_valid=True, command=entry))
                    async with self._lock:
                        if entry.index > self._last_applied:
                            self._last_applied = entry.index
                        waiter = self._waiters.pop(entry.index, None)
                        if waiter is not None:
                            w_term, fut = waiter
                            if not fut.done():
                                if w_term == entry.term:
                                    fut.set_result(None)
                                else:
                                    fut.set_exception(
                                        LeadershipLostError("leadership lost before commit")
                                    )
        except asyncio.CancelledError:
            return

    def _clock_now(self) -> float:
        assert self._clock is not None
        return self._clock()

    def _last_log_index_locked(self) -> int:
        return self._log[-1].index

    def _last_log_term_locked(self) -> int:
        return self._log[-1].term

    def _entry_term_locked(self, index: int) -> int:
        if index < self._snapshot_index or index > self._last_log_index_locked():
            return 0
        return self._log[index - self._snapshot_index].term

    def _entries_from_locked(self, start_index: int) -> list[LogEntry]:
        if start_index <= self._snapshot_index or start_index > self._last_log_index_locked():
            return []
        src = self._log[start_index - self._snapshot_index :]
        return [
            LogEntry(index=e.index, term=e.term, type=e.type, data=bytes(e.data))
            for e in src
        ]

    def _reset_election_timer_locked(self) -> None:
        span = self._cfg.election_timeout_max - self._cfg.election_timeout_min
        jitter = self._rng.random() * span if span > 0 else 0.0
        self._election_deadline = self._clock_now() + self._cfg.election_timeout_min + jitter

    def _fail_all_waiters_locked(self, err: Exception) -> None:
        for _, (_, fut) in list(self._waiters.items()):
            if not fut.done():
                fut.set_exception(err)
        self._waiters.clear()

    def _signal_apply(self) -> None:
        self._apply_event.set()

    def _trigger_replication(self) -> None:
        self._replicate_event.set()

    def _spawn(self, coro: Coroutine[Any, Any, Any]) -> asyncio.Task[Any]:
        task = asyncio.create_task(coro)
        self._rpc_tasks.add(task)
        task.add_done_callback(self._on_task_done)
        return task

    def _on_task_done(self, task: asyncio.Task[Any]) -> None:
        self._rpc_tasks.discard(task)
        if task.cancelled():
            return
        exc = task.exception()
        if exc is not None:
            self._logger.error("unhandled background raft task error: %s", exc)
