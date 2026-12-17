from __future__ import annotations

import asyncio
import random
import time
from collections.abc import Callable

import pytest

from raftkv.raft import (
    AppendEntriesArgs,
    AppendEntriesReply,
    ApplyMsg,
    CommandType,
    Config,
    HardState,
    InstallSnapshotArgs,
    InstallSnapshotReply,
    LeadershipLostError,
    LogEntry,
    NotLeaderError,
    PeerConfig,
    Raft,
    RaftTimeoutError,
    RequestVoteArgs,
    RequestVoteReply,
    Role,
    ShutdownError,
    Snapshot,
)


class FakeClock:
    def __init__(self, initial: float = 0.0) -> None:
        self.now = initial

    def __call__(self) -> float:
        return self.now

    def advance(self, seconds: float) -> None:
        self.now += seconds


class MemStorage:
    """In-memory Raft Storage supporting persistence across node restarts and fault injection."""

    def __init__(self) -> None:
        self.hs = HardState()
        self.logs: list[LogEntry] = []
        self.snap = Snapshot()
        self.fail_hard_state: Exception | None = None
        self.fail_append: Exception | None = None
        self.fail_truncate: Exception | None = None
        self.fail_snapshot: Exception | None = None

    async def load_hard_state(self) -> HardState:
        return HardState(current_term=self.hs.current_term, voted_for=self.hs.voted_for)

    async def save_hard_state(self, hs: HardState) -> None:
        if self.fail_hard_state is not None:
            raise self.fail_hard_state
        self.hs = HardState(current_term=hs.current_term, voted_for=hs.voted_for)

    async def load_logs(self) -> list[LogEntry]:
        return [
            LogEntry(index=e.index, term=e.term, type=e.type, data=bytes(e.data))
            for e in self.logs
        ]

    async def append_logs(self, entries: list[LogEntry]) -> None:
        if self.fail_append is not None:
            raise self.fail_append
        by_idx = {e.index: e for e in self.logs}
        for e in entries:
            by_idx[e.index] = LogEntry(
                index=e.index, term=e.term, type=e.type, data=bytes(e.data)
            )
        self.logs = [by_idx[k] for k in sorted(by_idx)]

    async def truncate_suffix(self, from_index: int) -> None:
        if self.fail_truncate is not None:
            raise self.fail_truncate
        self.logs = [e for e in self.logs if e.index < from_index]

    async def compact_prefix(self, up_to_index: int) -> None:
        self.logs = [e for e in self.logs if e.index > up_to_index]

    async def load_snapshot(self) -> Snapshot:
        return Snapshot(
            last_included_index=self.snap.last_included_index,
            last_included_term=self.snap.last_included_term,
            data=bytes(self.snap.data),
        )

    async def save_snapshot(self, snap: Snapshot) -> None:
        if self.fail_snapshot is not None:
            raise self.fail_snapshot
        self.snap = Snapshot(
            last_included_index=snap.last_included_index,
            last_included_term=snap.last_included_term,
            data=bytes(snap.data),
        )
        self.logs = [e for e in self.logs if e.index > snap.last_included_index]


class MemNetwork:
    def __init__(self, seed: int = 42) -> None:
        self.nodes: dict[str, Raft | None] = {}
        self.disconnected: set[str] = set()
        self.blocked_links: set[tuple[str, str]] = set()
        self.drop_rate: float = 0.0
        self.max_delay: float = 0.0
        self.drop_snapshots: int = 0
        self.reorder_delays: dict[tuple[str, int], float] = {}
        self.rng = random.Random(seed)
        self.on_append_reply: Callable[[str, str, AppendEntriesArgs, AppendEntriesReply], None] | None = None

    def register(self, node_id: str, rf: Raft | None) -> None:
        self.nodes[node_id] = rf

    def set_disconnected(self, node_id: str, down: bool) -> None:
        if down:
            self.disconnected.add(node_id)
        else:
            self.disconnected.discard(node_id)

    def set_faults(self, drop_rate: float, max_delay: float) -> None:
        self.drop_rate = drop_rate
        self.max_delay = max_delay


class MemTransport:
    def __init__(self, self_id: str, net: MemNetwork) -> None:
        self.self_id = self_id
        self.net = net

    async def _route(
        self, peer_id: str, timeout: float, *, is_snapshot: bool = False, prev_idx: int = -1
    ) -> Raft:
        if (
            self.self_id in self.net.disconnected
            or peer_id in self.net.disconnected
            or (self.self_id, peer_id) in self.net.blocked_links
        ):
            raise ConnectionError("network unreachable")

        if is_snapshot and self.net.drop_snapshots > 0:
            self.net.drop_snapshots -= 1
            raise ConnectionError("simulated InstallSnapshot drop")

        if self.net.drop_rate > 0 and self.net.rng.random() < self.net.drop_rate:
            raise ConnectionError("simulated packet drop")

        delay = self.net.reorder_delays.pop((peer_id, prev_idx), 0.0)
        if delay == 0.0 and self.net.max_delay > 0:
            delay = self.net.rng.random() * self.net.max_delay

        if delay > 0:
            await asyncio.sleep(min(delay, timeout))
            if delay > timeout:
                raise TimeoutError("simulated RPC timeout")

        rf = self.net.nodes.get(peer_id)
        if rf is None:
            raise ConnectionError(f"peer {peer_id} offline")
        return rf

    async def send_request_vote(
        self, peer_id: str, args: RequestVoteArgs, timeout: float
    ) -> RequestVoteReply:
        rf = await self._route(peer_id, timeout)
        return await rf.handle_request_vote(args)

    async def send_append_entries(
        self, peer_id: str, args: AppendEntriesArgs, timeout: float
    ) -> AppendEntriesReply:
        rf = await self._route(peer_id, timeout, prev_idx=args.prev_log_index)
        reply = await rf.handle_append_entries(args)
        if self.net.on_append_reply is not None:
            self.net.on_append_reply(self.self_id, peer_id, args, reply)
        return reply

    async def send_install_snapshot(
        self, peer_id: str, args: InstallSnapshotArgs, timeout: float
    ) -> InstallSnapshotReply:
        rf = await self._route(peer_id, timeout, is_snapshot=True)
        return await rf.handle_install_snapshot(args)


class RaftTestCluster:
    def __init__(self, count: int = 3, *, seed: int = 100) -> None:
        self.net = MemNetwork(seed=seed)
        self.ids = [f"node{i}" for i in range(1, count + 1)]
        self.stores = {nid: MemStorage() for nid in self.ids}
        self.nodes: dict[str, Raft] = {}
        self.apply_tasks: dict[str, asyncio.Task[None]] = {}
        self.applied: dict[str, dict[int, bytes]] = {nid: {} for nid in self.ids}
        self.snapshots: dict[str, Snapshot] = {}
        self.seed = seed

    def _peers_for(self, nid: str) -> list[PeerConfig]:
        return [
            PeerConfig(id=pid, raft_addr=pid, http_addr=pid)
            for pid in self.ids
            if pid != nid
        ]

    async def start_all(self) -> None:
        for i, nid in enumerate(self.ids):
            await self.start_node(nid, seed=self.seed + i)

    async def start_node(self, nid: str, *, seed: int | None = None) -> None:
        if nid in self.nodes:
            return
        apply_q: asyncio.Queue[ApplyMsg] = asyncio.Queue()
        cfg = Config(
            self=PeerConfig(id=nid, raft_addr=nid, http_addr=nid),
            peers=self._peers_for(nid),
            election_timeout_min=0.080,
            election_timeout_max=0.160,
            heartbeat_interval=0.025,
            rpc_timeout=0.050,
            seed=seed if seed is not None else self.seed + hash(nid) % 100,
        )
        rf = await Raft.create(cfg, self.stores[nid], MemTransport(nid, self.net), apply_q)
        self.nodes[nid] = rf
        self.net.register(nid, rf)

        async def drain() -> None:
            try:
                while True:
                    msg = await apply_q.get()
                    if msg.snapshot_valid and msg.snapshot is not None:
                        self.snapshots[nid] = msg.snapshot
                    elif msg.command_valid and msg.command is not None:
                        if msg.command.type == CommandType.SET:
                            self.applied[nid][msg.command.index] = msg.command.data
            except asyncio.CancelledError:
                return

        self.apply_tasks[nid] = asyncio.create_task(drain())
        rf.start()

    async def stop_node(self, nid: str) -> None:
        rf = self.nodes.pop(nid, None)
        if rf is not None:
            self.net.register(nid, None)
            await rf.stop()
        t = self.apply_tasks.pop(nid, None)
        if t is not None:
            t.cancel()
            await asyncio.gather(t, return_exceptions=True)

    async def shutdown(self) -> None:
        for nid in list(self.ids):
            await self.stop_node(nid)

    async def wait_leader(self, timeout: float = 2.5) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            leaders: list[str] = []
            for nid in self.ids:
                rf = self.nodes.get(nid)
                if rf is None or nid in self.net.disconnected:
                    continue
                ok, _, _ = await rf.is_leader()
                if ok:
                    leaders.append(nid)
            if len(leaders) == 1:
                return leaders[0]
            await asyncio.sleep(0.015)
        raise AssertionError("timed out waiting for a single leader")

    async def wait_applied_all(
        self, index: int, node_ids: list[str], timeout: float = 3.0
    ) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            ok = True
            for nid in node_ids:
                rf = self.nodes.get(nid)
                if rf is None or (await rf.status()).last_applied < index:
                    ok = False
                    break
            if ok:
                return
            await asyncio.sleep(0.015)
        raise AssertionError(f"timed out waiting for {node_ids} to apply index {index}")


@pytest.mark.asyncio
async def test_initial_election() -> None:
    tc = RaftTestCluster(3, seed=11)
    await tc.start_all()
    try:
        leader = await tc.wait_leader()
        await asyncio.sleep(0.25)
        leader2 = await tc.wait_leader(timeout=0.5)
        assert leader == leader2
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_deterministic_clock_election_and_heartbeat() -> None:
    clock = FakeClock(100.0)
    net = MemNetwork(seed=7)
    stores = {nid: MemStorage() for nid in ("n1", "n2", "n3")}
    nodes: dict[str, Raft] = {}

    for i, nid in enumerate(("n1", "n2", "n3")):
        peers = [PeerConfig(id=p, raft_addr=p, http_addr=p) for p in ("n1", "n2", "n3") if p != nid]
        cfg = Config(
            self=PeerConfig(id=nid, raft_addr=nid, http_addr=nid),
            peers=peers,
            election_timeout_min=0.30,
            election_timeout_max=0.60,
            heartbeat_interval=0.10,
            rpc_timeout=0.05,
            seed=100 + i,
            clock=clock,
        )
        rf = await Raft.create(cfg, stores[nid], MemTransport(nid, net), asyncio.Queue())
        nodes[nid] = rf
        net.register(nid, rf)

    # At t=100.0, election deadlines are in [100.30, 100.60]. No election should fire.
    for rf in nodes.values():
        await rf.maybe_start_election()
        assert (await rf.status()).term == 0

    # Advance clock past max election timeout (0.61s) and trigger n1 election deterministically.
    clock.advance(0.61)
    await nodes["n1"].maybe_start_election()
    await asyncio.sleep(0.02)

    is_leader, term, _ = await nodes["n1"].is_leader()
    assert is_leader is True
    assert term == 1
    assert stores["n1"].hs.current_term == 1
    assert stores["n1"].hs.voted_for == "n1"

    for rf in nodes.values():
        await rf.stop()


@pytest.mark.asyncio
async def test_request_vote_rejections_stale_term_already_voted_outdated_log() -> None:
    store = MemStorage()
    await store.save_hard_state(HardState(current_term=3, voted_for="n2"))
    await store.append_logs(
        [
            LogEntry(index=1, term=1, type=CommandType.SET, data=b"a"),
            LogEntry(index=2, term=3, type=CommandType.SET, data=b"b"),
        ]
    )
    rf = await Raft.create(
        Config(
            self=PeerConfig("n1", "n1", "n1"),
            peers=[PeerConfig("n2", "n2", "n2"), PeerConfig("n3", "n3", "n3")],
        ),
        store,
        MemTransport("n1", MemNetwork()),
        asyncio.Queue(),
    )

    # 1. Reject stale term.
    r1 = await rf.handle_request_vote(
        RequestVoteArgs(term=2, candidate_id="n3", last_log_index=10, last_log_term=5)
    )
    assert r1 == RequestVoteReply(term=3, vote_granted=False)

    # 2. Reject different candidate in same term (already voted for n2).
    r2 = await rf.handle_request_vote(
        RequestVoteArgs(term=3, candidate_id="n3", last_log_index=10, last_log_term=3)
    )
    assert r2 == RequestVoteReply(term=3, vote_granted=False)

    # 3. Allow idempotent vote reply for n2 in same term if log is up-to-date.
    r3 = await rf.handle_request_vote(
        RequestVoteArgs(term=3, candidate_id="n2", last_log_index=2, last_log_term=3)
    )
    assert r3 == RequestVoteReply(term=3, vote_granted=True)

    # 4. Higher term steps down and clears vote, but rejects outdated candidate log (term 2 < 3).
    r4 = await rf.handle_request_vote(
        RequestVoteArgs(term=4, candidate_id="n3", last_log_index=99, last_log_term=2)
    )
    assert r4 == RequestVoteReply(term=4, vote_granted=False)
    assert (await rf.status()).term == 4

    # 5. Same last_log_term (3) but shorter index (1 < 2) must be rejected.
    r5 = await rf.handle_request_vote(
        RequestVoteArgs(term=4, candidate_id="n3", last_log_index=1, last_log_term=3)
    )
    assert r5 == RequestVoteReply(term=4, vote_granted=False)

    # 6. Up-to-date candidate in term 4 wins vote.
    r6 = await rf.handle_request_vote(
        RequestVoteArgs(term=4, candidate_id="n3", last_log_index=2, last_log_term=3)
    )
    assert r6 == RequestVoteReply(term=4, vote_granted=True)


@pytest.mark.asyncio
async def test_append_entries_log_consistency_and_fast_rollback() -> None:
    store = MemStorage()
    await store.append_logs(
        [
            LogEntry(index=1, term=1, type=CommandType.SET),
            LogEntry(index=2, term=2, type=CommandType.SET),
            LogEntry(index=3, term=2, type=CommandType.SET),
            LogEntry(index=4, term=2, type=CommandType.SET),
        ]
    )
    rf = await Raft.create(
        Config(self=PeerConfig("n1", "n1", "n1")),
        store,
        MemTransport("n1", MemNetwork()),
        asyncio.Queue(),
    )

    # PrevLogIndex past end -> ConflictTerm=0, ConflictIndex=5.
    r_gap = await rf.handle_append_entries(
        AppendEntriesArgs(term=3, leader_id="n2", prev_log_index=10, prev_log_term=2)
    )
    assert r_gap.success is False
    assert r_gap.conflict_term == 0
    assert r_gap.conflict_index == 5

    # Conflicting term at index 4 (term 2 != 3) -> ConflictTerm=2, ConflictIndex=2 (first of term 2).
    r_conflict = await rf.handle_append_entries(
        AppendEntriesArgs(term=3, leader_id="n2", prev_log_index=4, prev_log_term=3)
    )
    assert r_conflict.success is False
    assert r_conflict.conflict_term == 2
    assert r_conflict.conflict_index == 2

    # Valid prefix at index 1 overwrites conflicting suffix 2..4 with term 3 entries.
    r_ok = await rf.handle_append_entries(
        AppendEntriesArgs(
            term=3,
            leader_id="n2",
            prev_log_index=1,
            prev_log_term=1,
            entries=[
                LogEntry(index=2, term=3, type=CommandType.SET, data=b"new2"),
                LogEntry(index=3, term=3, type=CommandType.SET, data=b"new3"),
            ],
            leader_commit=3,
        )
    )
    assert r_ok.success is True
    logs = await store.load_logs()
    assert [(e.index, e.term, e.data) for e in logs] == [
        (1, 1, b""),
        (2, 3, b"new2"),
        (3, 3, b"new3"),
    ]
    assert (await rf.status()).commit_index == 3


@pytest.mark.asyncio
async def test_figure2_rule5_does_not_commit_conflicting_tail() -> None:
    store = MemStorage()
    await store.append_logs(
        [
            LogEntry(index=1, term=1, type=CommandType.SET, data=b"a"),
            LogEntry(index=2, term=1, type=CommandType.SET, data=b"b"),
            LogEntry(index=3, term=1, type=CommandType.SET, data=b"stale-uncommitted"),
        ]
    )
    rf = await Raft.create(
        Config(
            self=PeerConfig("n1", "n1", "n1"),
            peers=[PeerConfig("n2", "n2", "n2"), PeerConfig("n3", "n3", "n3")],
        ),
        store,
        MemTransport("n1", MemNetwork()),
        asyncio.Queue(),
    )

    reply = await rf.handle_append_entries(
        AppendEntriesArgs(
            term=2,
            leader_id="n2",
            prev_log_index=1,
            prev_log_term=1,
            entries=[],
            leader_commit=3,
        )
    )
    assert reply.success is True
    assert (await rf.status()).commit_index == 1


@pytest.mark.asyncio
async def test_current_term_commit_restriction_5_4_2() -> None:
    # Verify Raft §5.4.2: a leader in term 3 does NOT commit an entry from term 1
    # directly by counting replicas, until a term-3 entry is committed.
    net = MemNetwork(seed=1)
    stores = {nid: MemStorage() for nid in ("n1", "n2", "n3")}
    # Pre-seed n1 and n2 with an uncommitted entry from old term 1 at index 1.
    for nid in ("n1", "n2"):
        await stores[nid].append_logs([LogEntry(index=1, term=1, type=CommandType.SET, data=b"old")])
        await stores[nid].save_hard_state(HardState(current_term=2, voted_for="n1"))

    nodes: dict[str, Raft] = {}
    for nid in ("n1", "n2", "n3"):
        peers = [PeerConfig(id=p, raft_addr=p, http_addr=p) for p in ("n1", "n2", "n3") if p != nid]
        rf = await Raft.create(
            Config(self=PeerConfig(nid, nid, nid), peers=peers),
            stores[nid],
            MemTransport(nid, net),
            asyncio.Queue(),
        )
        nodes[nid] = rf
        net.register(nid, rf)

    # Disconnect n3 and manually make n1 win an election at term 3 WITHOUT auto-noop running
    # via background loops; instead test via HandleRequestVote + explicit _become_leader_locked
    # check: when n1 becomes leader in term 3, it appends a term-3 NOOP at index 2.
    # Replicating only index 1 (term 1) would NOT advance commit_index; replicating index 2
    # (term 3) commits both 1 and 2 together!
    net.set_disconnected("n3", True)
    nodes["n1"]._current_term = 3  # noqa: SLF001
    await stores["n1"].save_hard_state(HardState(current_term=3, voted_for="n1"))
    nodes["n1"]._state = Role.LEADER  # noqa: SLF001
    nodes["n1"]._next_index = {"n2": 2, "n3": 2}  # noqa: SLF001
    nodes["n1"]._match_index = {"n2": 1, "n3": 0}  # noqa: SLF001

    # Simulate match_index[n2]=1 in term 3: entry 1 has term 1 != 3, so commit_index stays 0!
    nodes["n1"]._advance_commit_index_locked()  # noqa: SLF001
    assert (await nodes["n1"].status()).commit_index == 0

    # Now append a term-3 entry at index 2 and replicate to n2: both 1 and 2 commit!
    e2 = LogEntry(index=2, term=3, type=CommandType.NOOP)
    await stores["n1"].append_logs([e2])
    nodes["n1"]._log.append(e2)  # noqa: SLF001
    nodes["n1"]._match_index["n2"] = 2  # noqa: SLF001
    nodes["n1"]._advance_commit_index_locked()  # noqa: SLF001
    assert (await nodes["n1"].status()).commit_index == 2


@pytest.mark.asyncio
async def test_stale_rejection_does_not_regress_next_index() -> None:
    tc = RaftTestCluster(3, seed=21)
    await tc.start_all()
    try:
        leader = await tc.wait_leader()
        follower = next(nid for nid in tc.ids if nid != leader)

        idx, _ = await tc.nodes[leader].propose(CommandType.SET, b"first", timeout=2.0)
        await tc.wait_applied_all(idx, tc.ids)

        # Verify match_index >= idx on leader.
        st = await tc.nodes[leader].status()
        matched = st.peers[follower].match_index
        assert matched >= idx

        # Inject a delayed/stale AppendEntries reply with success=False for prev_idx < matched.
        # Even if a delayed RPC rejected an older prev_idx, next_index must stay >= match_index + 1.
        tc.net.reorder_delays[(follower, idx - 1)] = 0.04
        # Directly feed a stale rejection scenario through _replicate_to_peer by forcing
        # next_index briefly to matched (prev_idx = matched - 1 < matched) while match_index == matched.
        rf = tc.nodes[leader]
        async with rf._lock:  # noqa: SLF001
            rf._next_index[follower] = matched  # noqa: SLF001
        await rf.broadcast_append_entries()
        await asyncio.sleep(0.08)

        st_after = await rf.status()
        assert st_after.peers[follower].next_index >= st_after.peers[follower].match_index + 1
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_re_election_after_leader_crash() -> None:
    tc = RaftTestCluster(3, seed=31)
    await tc.start_all()
    try:
        old_leader = await tc.wait_leader()
        old_term = (await tc.nodes[old_leader].status()).term

        await tc.stop_node(old_leader)
        new_leader = await tc.wait_leader()
        assert new_leader != old_leader
        assert (await tc.nodes[new_leader].status()).term > old_term

        # Restart old leader; it must rejoin as follower.
        await tc.start_node(old_leader)
        await asyncio.sleep(0.20)
        is_leader, _, _ = await tc.nodes[old_leader].is_leader()
        assert is_leader is False
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_basic_replication_and_follower_crash() -> None:
    tc = RaftTestCluster(3, seed=41)
    await tc.start_all()
    try:
        leader = await tc.wait_leader()
        follower = next(nid for nid in tc.ids if nid != leader)

        tc.net.set_disconnected(follower, True)
        last_idx = 0
        for i in range(1, 6):
            last_idx, _ = await tc.nodes[leader].propose(
                CommandType.SET, f"val-{i}".encode(), timeout=2.0
            )

        tc.net.set_disconnected(follower, False)
        await tc.wait_applied_all(last_idx, tc.ids)

        assert tc.applied[follower] == tc.applied[leader]
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_network_partition_majority_minority() -> None:
    tc = RaftTestCluster(3, seed=51)
    await tc.start_all()
    try:
        old_leader = await tc.wait_leader()
        tc.net.set_disconnected(old_leader, True)

        # Isolated old leader cannot commit writes.
        with pytest.raises((RaftTimeoutError, ShutdownError, Exception)):
            await tc.nodes[old_leader].propose(
                CommandType.SET, b"uncommitted-minority", timeout=0.30
            )

        new_leader = await tc.wait_leader()
        assert new_leader != old_leader

        idx, _ = await tc.nodes[new_leader].propose(
            CommandType.SET, b"committed-majority", timeout=2.0
        )

        tc.net.set_disconnected(old_leader, False)
        await tc.wait_applied_all(idx, tc.ids)

        assert tc.applied[old_leader][idx] == b"committed-majority"
        for nid in tc.ids:
            assert tc.applied[nid] == tc.applied[new_leader]
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_linearizable_read_rejects_partitioned_leader() -> None:
    tc = RaftTestCluster(3, seed=61)
    await tc.start_all()
    try:
        old_leader = await tc.wait_leader()
        await tc.nodes[old_leader].propose(CommandType.SET, b"v1", timeout=2.0)

        tc.net.set_disconnected(old_leader, True)
        new_leader = await tc.wait_leader()
        assert new_leader != old_leader

        idx2, _ = await tc.nodes[new_leader].propose(CommandType.SET, b"v2", timeout=2.0)

        with pytest.raises((LeadershipLostError, NotLeaderError, RaftTimeoutError)):
            await tc.nodes[old_leader].read_index(timeout=0.30)

        read_idx = await tc.nodes[new_leader].read_index(timeout=2.0)
        assert read_idx >= idx2
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_concurrent_proposals_and_multiple_elections() -> None:
    tc = RaftTestCluster(3, seed=71)
    await tc.start_all()
    try:
        async def worker(wid: int) -> None:
            for step in range(3):
                payload = f"w{wid}-s{step}".encode()
                committed = False
                for _ in range(15):
                    leader_rf: Raft | None = None
                    for nid in tc.ids:
                        rf = tc.nodes.get(nid)
                        if rf is not None:
                            ok, _, _ = await rf.is_leader()
                            if ok:
                                leader_rf = rf
                                break
                    if leader_rf is None:
                        await asyncio.sleep(0.04)
                        continue
                    try:
                        await leader_rf.propose(CommandType.SET, payload, timeout=0.6)
                        committed = True
                        break
                    except Exception:
                        await asyncio.sleep(0.03)
                assert committed, f"worker {wid} step {step} failed"

        workers = [asyncio.create_task(worker(w)) for w in range(10)]

        for _ in range(2):
            await asyncio.sleep(0.12)
            l_id = await tc.wait_leader()
            await tc.stop_node(l_id)
            await tc.wait_leader()
            await tc.start_node(l_id)

        await asyncio.gather(*workers)

        leader = await tc.wait_leader()
        final_idx = (await tc.nodes[leader].status()).last_log_index
        await tc.wait_applied_all(final_idx, tc.ids)

        for nid in tc.ids:
            assert tc.applied[nid] == tc.applied[leader]
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_snapshot_and_install_snapshot() -> None:
    tc = RaftTestCluster(3, seed=81)
    await tc.start_all()
    try:
        leader = await tc.wait_leader()
        laggard = next(nid for nid in tc.ids if nid != leader)

        tc.net.set_disconnected(laggard, True)
        snap_idx = 0
        for i in range(1, 9):
            idx, _ = await tc.nodes[leader].propose(
                CommandType.SET, f"item-{i}".encode(), timeout=2.0
            )
            if i == 5:
                snap_idx = idx

        await tc.wait_applied_all(snap_idx, [leader])
        await tc.nodes[leader].snapshot(snap_idx, b'{"snapshot":"state-at-5"}')
        assert (await tc.nodes[leader].status()).snapshot_index == snap_idx

        tc.net.set_disconnected(laggard, False)
        last_idx = (await tc.nodes[leader].status()).last_log_index
        await tc.wait_applied_all(last_idx, tc.ids)

        assert laggard in tc.snapshots
        assert tc.snapshots[laggard].last_included_index == snap_idx
        assert tc.snapshots[laggard].data == b'{"snapshot":"state-at-5"}'
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_snapshot_installation_interrupted_and_retried() -> None:
    tc = RaftTestCluster(3, seed=91)
    await tc.start_all()
    try:
        leader = await tc.wait_leader()
        laggard = next(nid for nid in tc.ids if nid != leader)

        tc.net.set_disconnected(laggard, True)
        snap1_idx = 0
        for i in range(1, 7):
            snap1_idx, _ = await tc.nodes[leader].propose(
                CommandType.SET, f"s1-{i}".encode(), timeout=2.0
            )
        await tc.wait_applied_all(snap1_idx, [leader])
        await tc.nodes[leader].snapshot(snap1_idx, b"snap-1")

        # Drop initial InstallSnapshot RPCs, reconnect laggard, and advance to snap-2.
        tc.net.drop_snapshots = 2
        tc.net.set_disconnected(laggard, False)

        snap2_idx = 0
        for i in range(1, 7):
            snap2_idx, _ = await tc.nodes[leader].propose(
                CommandType.SET, f"s2-{i}".encode(), timeout=2.0
            )
        await tc.wait_applied_all(snap2_idx, [leader])
        await tc.nodes[leader].snapshot(snap2_idx, b"snap-2")

        await tc.wait_applied_all(snap2_idx, tc.ids, timeout=4.0)
        assert tc.net.drop_snapshots == 0
        got = tc.snapshots[laggard]
        assert got.last_included_index in (snap1_idx, snap2_idx)
        for idx in range(got.last_included_index + 1, snap2_idx + 1):
            assert tc.applied[laggard][idx] == tc.applied[leader][idx]
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_chaos_delayed_and_dropped_rpcs() -> None:
    tc = RaftTestCluster(3, seed=111)
    await tc.start_all()
    stop_mon = False
    leaders_by_term: dict[int, str] = {}

    async def election_safety_monitor() -> None:
        while not stop_mon:
            for nid in tc.ids:
                rf = tc.nodes.get(nid)
                if rf is None:
                    continue
                ok, term, _ = await rf.is_leader()
                if ok:
                    prev = leaders_by_term.get(term)
                    assert prev is None or prev == nid, (
                        f"ELECTION SAFETY VIOLATION term={term}: {prev} and {nid}"
                    )
                    leaders_by_term[term] = nid
            await asyncio.sleep(0.01)

    mon = asyncio.create_task(election_safety_monitor())
    try:
        tc.net.set_faults(drop_rate=0.25, max_delay=0.025)

        async def writer(wid: int) -> None:
            for s in range(5):
                payload = f"chaos-w{wid}-s{s}".encode()
                committed = False
                for _ in range(30):
                    leader_rf: Raft | None = None
                    for nid in tc.ids:
                        rf = tc.nodes.get(nid)
                        if rf is not None:
                            ok, _, _ = await rf.is_leader()
                            if ok:
                                leader_rf = rf
                                break
                    if leader_rf is None:
                        await asyncio.sleep(0.05)
                        continue
                    try:
                        await leader_rf.propose(CommandType.SET, payload, timeout=0.8)
                        committed = True
                        break
                    except Exception:
                        await asyncio.sleep(0.04)
                assert committed, f"chaos worker {wid} op {s} failed"

        writers = [asyncio.create_task(writer(w)) for w in range(6)]

        for _ in range(3):
            await asyncio.sleep(0.20)
            l_id = await tc.wait_leader(timeout=4.0)
            await tc.stop_node(l_id)
            await tc.wait_leader(timeout=4.0)
            await tc.start_node(l_id)

        await asyncio.gather(*writers)
        stop_mon = True
        await mon

        tc.net.set_faults(0.0, 0.0)
        leader = await tc.wait_leader(timeout=3.0)
        final_idx = (await tc.nodes[leader].status()).last_log_index
        await tc.wait_applied_all(final_idx, tc.ids, timeout=4.0)

        assert len(tc.applied[leader]) == 30
        for nid in tc.ids:
            assert tc.applied[nid] == tc.applied[leader]
    finally:
        stop_mon = True
        if not mon.done():
            mon.cancel()
            await asyncio.gather(mon, return_exceptions=True)
        await tc.shutdown()


@pytest.mark.asyncio
async def test_storage_io_failures_and_term_vote_persistence_before_ack() -> None:
    store = MemStorage()
    rf = await Raft.create(
        Config(
            self=PeerConfig("n1", "n1", "n1"),
            election_timeout_min=0.06,
            election_timeout_max=0.10,
            heartbeat_interval=0.02,
        ),
        store,
        MemTransport("n1", MemNetwork()),
        asyncio.Queue(),
    )
    rf.start()
    try:
        # Wait for single-node election.
        for _ in range(50):
            ok, _, _ = await rf.is_leader()
            if ok:
                break
            await asyncio.sleep(0.01)

        idx1, _ = await rf.propose(CommandType.SET, b"ok-1", timeout=1.0)

        # Fail AppendLogs -> propose raises without mutating last_log_index.
        store.fail_append = OSError("no space left on device")
        before_last = (await rf.status()).last_log_index
        with pytest.raises(OSError):
            await rf.propose(CommandType.SET, b"should-fail", timeout=1.0)
        assert (await rf.status()).last_log_index == before_last

        # Fail SaveSnapshot -> snapshot raises without advancing snapshot_index.
        store.fail_append = None
        store.fail_snapshot = OSError("disk I/O error")
        with pytest.raises(OSError):
            await rf.snapshot(idx1, b"snap")
        assert (await rf.status()).snapshot_index == 0

        # Fail SaveHardState -> RequestVote does NOT advance term or grant vote.
        store.fail_snapshot = None
        store.fail_hard_state = OSError("read-only filesystem")
        term_before = (await rf.status()).term
        reply = await rf.handle_request_vote(
            RequestVoteArgs(
                term=term_before + 1,
                candidate_id="n2",
                last_log_index=999,
                last_log_term=999,
            )
        )
        assert reply.vote_granted is False
        assert (await rf.status()).term == term_before

        # Clear fault and verify AppendEntries truncation error preserves log.
        store.fail_hard_state = None
        store.fail_truncate = OSError("I/O error")
        ae_fail = await rf.handle_append_entries(
            AppendEntriesArgs(
                term=term_before + 2,
                leader_id="n2",
                prev_log_index=0,
                prev_log_term=0,
                entries=[LogEntry(index=1, term=term_before + 2, type=CommandType.SET)],
            )
        )
        assert ae_fail.success is False
    finally:
        await rf.stop()


@pytest.mark.asyncio
async def test_async_task_cancellation_and_clean_shutdown() -> None:
    tc = RaftTestCluster(3, seed=121)
    await tc.start_all()
    try:
        leader = await tc.wait_leader()
        # Disconnect peers so a proposal blocks, then cancel the proposal task cleanly.
        for nid in tc.ids:
            if nid != leader:
                tc.net.set_disconnected(nid, True)

        propose_task = asyncio.create_task(
            tc.nodes[leader].propose(CommandType.SET, b"cancel-me", timeout=5.0)
        )
        await asyncio.sleep(0.05)
        propose_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await propose_task

        # Stop node cleanly; all loop & RPC tasks must be drained and waiters cleared.
        rf = tc.nodes[leader]
        await tc.stop_node(leader)
        assert len(rf._loop_tasks) == 0  # noqa: SLF001
        assert len(rf._rpc_tasks) == 0  # noqa: SLF001
        assert len(rf._waiters) == 0  # noqa: SLF001
    finally:
        await tc.shutdown()


@pytest.mark.asyncio
async def test_per_peer_replication_serialized_including_snapshot() -> None:
    net = MemNetwork(seed=131)
    in_flight: dict[str, int] = {"node2": 0, "node3": 0}
    max_in_flight: dict[str, int] = {"node2": 0, "node3": 0}

    class SerialCheckTransport(MemTransport):
        async def send_append_entries(
            self, peer_id: str, args: AppendEntriesArgs, timeout: float
        ) -> AppendEntriesReply:
            in_flight[peer_id] = in_flight.get(peer_id, 0) + 1
            max_in_flight[peer_id] = max(max_in_flight.get(peer_id, 0), in_flight[peer_id])
            try:
                await asyncio.sleep(0.015)
                return await super().send_append_entries(peer_id, args, timeout)
            finally:
                in_flight[peer_id] -= 1

        async def send_install_snapshot(
            self, peer_id: str, args: InstallSnapshotArgs, timeout: float
        ) -> InstallSnapshotReply:
            in_flight[peer_id] = in_flight.get(peer_id, 0) + 1
            max_in_flight[peer_id] = max(max_in_flight.get(peer_id, 0), in_flight[peer_id])
            try:
                await asyncio.sleep(0.025)
                return await super().send_install_snapshot(peer_id, args, timeout)
            finally:
                in_flight[peer_id] -= 1

    stores = {nid: MemStorage() for nid in ("node1", "node2", "node3")}
    nodes: dict[str, Raft] = {}
    for i, nid in enumerate(("node1", "node2", "node3")):
        peers = [
            PeerConfig(p, p, p) for p in ("node1", "node2", "node3") if p != nid
        ]
        # Deterministically elect node1 first so SerialCheckTransport is always exercised.
        emin, emax = (0.04, 0.06) if nid == "node1" else (0.30, 0.50)
        rf = await Raft.create(
            Config(
                self=PeerConfig(nid, nid, nid),
                peers=peers,
                election_timeout_min=emin,
                election_timeout_max=emax,
                heartbeat_interval=0.02,
                rpc_timeout=0.10,
                seed=200 + i,
            ),
            stores[nid],
            SerialCheckTransport(nid, net) if nid == "node1" else MemTransport(nid, net),
            asyncio.Queue(),
        )
        nodes[nid] = rf
        net.register(nid, rf)
        rf.start()

    try:
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            ok, _, _ = await nodes["node1"].is_leader()
            if ok:
                break
            await asyncio.sleep(0.01)
        assert (await nodes["node1"].is_leader())[0] is True

        # Fire 15 concurrent proposals, then isolate node2, snapshot, and replay via InstallSnapshot.
        await asyncio.gather(
            *[
                nodes["node1"].propose(CommandType.SET, f"k{i}".encode(), timeout=2.0)
                for i in range(15)
            ]
        )

        net.set_disconnected("node2", True)
        snap_results = await asyncio.gather(
            *[
                nodes["node1"].propose(CommandType.SET, f"snap-{i}".encode(), timeout=2.0)
                for i in range(5)
            ]
        )
        snap_idx = max(idx for idx, _ in snap_results)
        await nodes["node1"].snapshot(snap_idx, b"serialized-snapshot-payload")
        # Wait past one 15ms simulated flight window so any pre-snapshot AppendEntries
        # fails while node2 is disconnected, forcing InstallSnapshot on reconnect.
        await asyncio.sleep(0.04)

        net.set_disconnected("node2", False)
        for _ in range(5):
            await nodes["node1"].broadcast_append_entries()
            await asyncio.sleep(0.005)
        await asyncio.sleep(0.20)

        assert max_in_flight["node2"] == 1
        assert max_in_flight["node3"] == 1
        assert (await nodes["node2"].status()).snapshot_index == snap_idx
    finally:
        for rf in nodes.values():
            await rf.stop()


@pytest.mark.asyncio
async def test_per_peer_lock_never_exceeds_one_under_burst_and_snapshot() -> None:
    net = MemNetwork(seed=141)
    in_flight: dict[str, int] = {"node2": 0, "node3": 0}
    max_in_flight: dict[str, int] = {"node2": 0, "node3": 0}

    class SerialTransport(MemTransport):
        async def send_append_entries(
            self, peer_id: str, args: AppendEntriesArgs, timeout: float
        ) -> AppendEntriesReply:
            if self.self_id == "node1":
                in_flight[peer_id] += 1
                max_in_flight[peer_id] = max(max_in_flight[peer_id], in_flight[peer_id])
            try:
                await asyncio.sleep(0.015)
                return await super().send_append_entries(peer_id, args, timeout)
            finally:
                if self.self_id == "node1":
                    in_flight[peer_id] -= 1

        async def send_install_snapshot(
            self, peer_id: str, args: InstallSnapshotArgs, timeout: float
        ) -> InstallSnapshotReply:
            if self.self_id == "node1":
                in_flight[peer_id] += 1
                max_in_flight[peer_id] = max(max_in_flight[peer_id], in_flight[peer_id])
            try:
                await asyncio.sleep(0.025)
                return await super().send_install_snapshot(peer_id, args, timeout)
            finally:
                if self.self_id == "node1":
                    in_flight[peer_id] -= 1

    stores = {nid: MemStorage() for nid in ("node1", "node2", "node3")}
    nodes: dict[str, Raft] = {}
    for nid in ("node1", "node2", "node3"):
        peers = [PeerConfig(p, p, p) for p in ("node1", "node2", "node3") if p != nid]
        # Give node1 much shorter election timeout so node1 reliably becomes leader.
        emin, emax = (0.04, 0.06) if nid == "node1" else (0.30, 0.50)
        rf = await Raft.create(
            Config(
                self=PeerConfig(nid, nid, nid),
                peers=peers,
                election_timeout_min=emin,
                election_timeout_max=emax,
                heartbeat_interval=0.015,
                rpc_timeout=0.10,
                seed=300,
            ),
            stores[nid],
            SerialTransport(nid, net),
            asyncio.Queue(),
        )
        nodes[nid] = rf
        net.register(nid, rf)
        rf.start()

    try:
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            ok, _, _ = await nodes["node1"].is_leader()
            if ok:
                break
            await asyncio.sleep(0.01)
        assert (await nodes["node1"].is_leader())[0] is True

        # Disconnect node3, burst 10 proposals + snapshot on node1, then reconnect node3.
        net.set_disconnected("node3", True)
        last_idx = 0
        results = await asyncio.gather(
            *[
                nodes["node1"].propose(CommandType.SET, f"burst-{i}".encode(), timeout=2.0)
                for i in range(10)
            ]
        )
        last_idx = max(idx for idx, _ in results)
        await asyncio.sleep(0.05)
        await nodes["node1"].snapshot(last_idx, b"snap-data")

        # Trigger overlapping broadcasts while node3 receives InstallSnapshot.
        net.set_disconnected("node3", False)
        for _ in range(5):
            await nodes["node1"].broadcast_append_entries()
            await asyncio.sleep(0.005)

        await asyncio.sleep(0.20)
        assert max_in_flight["node2"] == 1
        assert max_in_flight["node3"] == 1
        assert (await nodes["node3"].status()).snapshot_index == last_idx
    finally:
        for rf in nodes.values():
            await rf.stop()


@pytest.mark.asyncio
async def test_propose_cancellation_keeps_log_and_disk_consistent() -> None:
    class SlowAppendStorage(MemStorage):
        async def append_logs(self, entries: list[LogEntry]) -> None:
            await asyncio.sleep(0.05)
            await super().append_logs(entries)

    store = SlowAppendStorage()
    rf = await Raft.create(
        Config(
            self=PeerConfig("n1", "n1", "n1"),
            election_timeout_min=0.05,
            election_timeout_max=0.08,
            heartbeat_interval=0.02,
        ),
        store,
        MemTransport("n1", MemNetwork()),
        asyncio.Queue(),
    )
    rf.start()
    try:
        for _ in range(50):
            if (await rf.is_leader())[0]:
                break
            await asyncio.sleep(0.01)

        task = asyncio.create_task(rf.propose(CommandType.SET, b"cancelled-mid-write"))
        await asyncio.sleep(0.015)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        disk_logs = await store.load_logs()
        mem_last = (await rf.status()).last_log_index
        assert mem_last == len(disk_logs)
        assert mem_last == disk_logs[-1].index
    finally:
        await rf.stop()
