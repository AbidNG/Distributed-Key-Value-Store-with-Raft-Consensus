from __future__ import annotations

import asyncio
import socket
import sqlite3
import time
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest

from raftkv.kv import KVServer, StateMachine
from raftkv.raft import (
    ApplyMsg,
    Config,
    InstallSnapshotArgs,
    PeerConfig,
    Raft,
    Snapshot,
    StateMachineApplyError,
)
from raftkv.storage import SQLiteStore
from raftkv.transport import GRPCTransport
from raftkv.transport.grpc_transport import (
    _SNAPSHOT_HEADER_RESERVE_BYTES,
    DEFAULT_MAX_GRPC_MSG_BYTES,
)


def _free_addr() -> str:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        port = s.getsockname()[1]
    return f"127.0.0.1:{port}"


@dataclass
class ClusterNode:
    cfg: PeerConfig
    db_path: Path
    store: SQLiteStore
    transport: GRPCTransport
    rf: Raft
    sm: StateMachine
    srv: KVServer


class E2ECluster:
    def __init__(
        self,
        tmp_dir: Path,
        *,
        snapshot_threshold: int = 0,
        max_grpc_msg_bytes: int = DEFAULT_MAX_GRPC_MSG_BYTES,
        cors_origins: list[str] | None = None,
        retry_backoffs: tuple[float, ...] = (0.02, 0.05, 0.10),
    ) -> None:
        self.ids = ["node1", "node2", "node3"]
        self.configs = {
            nid: PeerConfig(id=nid, raft_addr=_free_addr(), http_addr=_free_addr())
            for nid in self.ids
        }
        self.db_paths = {nid: tmp_dir / f"{nid}.db" for nid in self.ids}
        self.nodes: dict[str, ClusterNode] = {}
        self.snapshot_threshold = snapshot_threshold
        self.max_grpc_msg_bytes = max_grpc_msg_bytes
        self.cors_origins = cors_origins
        self.retry_backoffs = retry_backoffs
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(12.0))

    def _remote_peers(self, nid: str) -> list[PeerConfig]:
        return [self.configs[pid] for pid in self.ids if pid != nid]

    async def start_all(self) -> None:
        for nid in self.ids:
            await self.start_node(nid)

    async def start_node(self, nid: str) -> None:
        if nid in self.nodes:
            return
        self_cfg = self.configs[nid]
        peers = self._remote_peers(nid)

        store = await SQLiteStore.open(self.db_paths[nid], no_sync=True)
        transport = GRPCTransport(
            nid,
            self_cfg.raft_addr,
            peers,
            max_message_bytes=self.max_grpc_msg_bytes,
        )
        apply_q: asyncio.Queue[ApplyMsg] = asyncio.Queue(maxsize=256)

        rf = await Raft.create(
            Config(
                self=self_cfg,
                peers=peers,
                election_timeout_min=0.120,
                election_timeout_max=0.240,
                heartbeat_interval=0.035,
                rpc_timeout=0.080,
                snapshot_threshold=self.snapshot_threshold,
                max_snapshot_bytes=max(
                    1024, self.max_grpc_msg_bytes - _SNAPSHOT_HEADER_RESERVE_BYTES
                ),
            ),
            store,
            transport,
            apply_q,
        )
        transport.set_handler(rf)
        sm = await StateMachine.create(
            rf,
            store,
            apply_q,
            snapshot_threshold=self.snapshot_threshold,
            retry_backoffs=self.retry_backoffs,
        )
        srv = KVServer(
            self_cfg,
            peers,
            rf,
            sm,
            store,
            transport,
            cors_origins=self.cors_origins,
        )

        await transport.start()
        sm.start()
        rf.start()
        await srv.start(self_cfg.http_addr)

        self.nodes[nid] = ClusterNode(
            cfg=self_cfg,
            db_path=self.db_paths[nid],
            store=store,
            transport=transport,
            rf=rf,
            sm=sm,
            srv=srv,
        )

    async def stop_node(self, nid: str) -> None:
        n = self.nodes.pop(nid, None)
        if n is None:
            return
        await n.srv.stop()
        await n.rf.stop()
        await n.sm.stop()
        await n.transport.stop()
        assert n.transport.active_channel_count == 0
        await n.store.close()

    async def shutdown_all(self) -> None:
        for nid in list(self.ids):
            await self.stop_node(nid)
        await self.client.aclose()

    async def wait_leader(self, timeout: float = 4.0) -> str:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            leaders: list[str] = []
            for nid in self.ids:
                n = self.nodes.get(nid)
                if n is None:
                    continue
                ok, _, _ = await n.rf.is_leader()
                if ok:
                    leaders.append(nid)
            if len(leaders) == 1:
                return leaders[0]
            await asyncio.sleep(0.02)
        raise AssertionError("timed out waiting for single leader")

    async def put_kv(self, node_id: str, key: str, value: str) -> tuple[int, dict[str, object]]:
        resp = await self.client.put(
            f"http://{self.configs[node_id].http_addr}/kv/{key}",
            json={"value": value},
        )
        return resp.status_code, resp.json()

    async def get_kv(
        self, node_id: str, key: str, *, local: bool = False
    ) -> tuple[int, dict[str, object]]:
        q = "?local=true" if local else ""
        resp = await self.client.get(f"http://{self.configs[node_id].http_addr}/kv/{key}{q}")
        return resp.status_code, resp.json()

    async def delete_kv(self, node_id: str, key: str) -> tuple[int, dict[str, object]]:
        resp = await self.client.delete(
            f"http://{self.configs[node_id].http_addr}/kv/{key}"
        )
        return resp.status_code, resp.json()

    async def wait_key_on_all(self, key: str, want: str, timeout: float = 4.0) -> None:
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            all_match = True
            for nid in self.ids:
                n = self.nodes.get(nid)
                if n is None:
                    all_match = False
                    break
                val, found = await n.store.get_kv(key)
                if not found or val != want:
                    all_match = False
                    break
            if all_match:
                return
            await asyncio.sleep(0.025)
        raise AssertionError(f"timed out waiting for {key}={want!r} across all nodes")


@pytest.mark.asyncio
async def test_cluster_startup_crud_forwarding_readiness_and_endpoints(tmp_path: Path) -> None:
    baseline_tasks = {t for t in asyncio.all_tasks() if not t.done()}
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        leader = await c.wait_leader()
        follower = next(nid for nid in c.ids if nid != leader)

        # Wait until follower also learns leader_id via AppendEntries so /ready returns 200.
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            r = await c.client.get(f"http://{c.configs[follower].http_addr}/ready")
            if r.status_code == 200:
                break
            await asyncio.sleep(0.02)
        assert r.status_code == 200
        assert r.json()["ready"] is True

        # Write via follower -> forwarded to leader.
        code, body = await c.put_kv(follower, "user:1", "Abid")
        assert code == 200
        assert body["leader_id"] == leader

        # Check ?redirect=true on follower returns 307 pointing to leader.
        redir = await c.client.put(
            f"http://{c.configs[follower].http_addr}/kv/redir_check?redirect=true",
            json={"value": "x"},
            follow_redirects=False,
        )
        assert redir.status_code == 307
        assert redir.headers["X-Raft-Leader"] == leader

        # Linearizable read from follower & leader.
        code, body = await c.get_kv(follower, "user:1")
        assert code == 200 and body == {"key": "user:1", "value": "Abid"}
        await c.wait_key_on_all("user:1", "Abid")

        # Update via leader.
        code, _ = await c.put_kv(leader, "user:1", "Abid-Updated")
        assert code == 200
        await c.wait_key_on_all("user:1", "Abid-Updated")

        # List keys via follower.
        lst = await c.client.get(f"http://{c.configs[follower].http_addr}/kv")
        assert lst.status_code == 200
        ljson = lst.json()
        assert ljson["count"] == 1 and ljson["items"]["user:1"] == "Abid-Updated"

        # Delete via follower.
        code, del_body = await c.delete_kv(follower, "user:1")
        assert code == 200 and del_body["deleted"] is True
        code, err_body = await c.get_kv(leader, "user:1")
        assert code == 404 and err_body["error"] == "key not found"

        # Malformed JSON returns structured 400.
        bad = await c.client.put(
            f"http://{c.configs[leader].http_addr}/kv/bad",
            content=b"{not-json",
            headers={"Content-Type": "application/json"},
        )
        assert bad.status_code == 400 and "error" in bad.json()

        # Verify all cluster, health, dashboard, and Prometheus metrics endpoints on all 3 nodes.
        for nid in c.ids:
            base = f"http://{c.configs[nid].http_addr}"
            for ep in (
                "/health",
                "/ready",
                "/cluster/status",
                "/cluster/leader",
                "/cluster/nodes",
                "/cluster/node",
                "/dashboard",
                "/",
                "/metrics",
            ):
                resp = await c.client.get(f"{base}{ep}")
                assert resp.status_code == 200, f"{nid} GET {ep} -> {resp.status_code}"

        status_json = (
            await c.client.get(f"http://{c.configs[follower].http_addr}/cluster/status")
        ).json()
        assert status_json["cluster_health"] == "healthy"
        assert status_json["total_nodes"] == 3
        assert status_json["online_nodes"] == 3
        assert status_json["current_leader"] == leader

        metrics_txt = (
            await c.client.get(f"http://{c.configs[leader].http_addr}/metrics")
        ).text
        for metric_name in (
            "raft_term",
            "raft_is_leader",
            "raft_commit_index",
            "raft_last_applied",
            "raft_elections_started_total",
            "raft_leader_elections_total",
            "raft_rpc_requests_total",
            "raft_proposal_duration_seconds",
            "raft_read_index_duration_seconds",
            "raft_snapshots_created_total",
        ):
            assert metric_name in metrics_txt
    finally:
        await c.shutdown_all()

    await asyncio.sleep(0.05)
    remaining = {t for t in asyncio.all_tasks() if not t.done()} - baseline_tasks
    assert not remaining, f"leaked asyncio tasks: {remaining}"


@pytest.mark.asyncio
async def test_cluster_leader_crash_replacement_and_recovery(tmp_path: Path) -> None:
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        old_leader = await c.wait_leader()
        assert (await c.put_kv(old_leader, "before_crash", "v1"))[0] == 200

        await c.stop_node(old_leader)
        new_leader = await c.wait_leader()
        assert new_leader != old_leader

        assert (await c.put_kv(new_leader, "during_outage", "v2"))[0] == 200

        await c.start_node(old_leader)
        await c.wait_key_on_all("before_crash", "v1")
        await c.wait_key_on_all("during_outage", "v2")

        is_leader, _, _ = await c.nodes[old_leader].rf.is_leader()
        assert is_leader is False
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_cluster_follower_crash_and_catchup(tmp_path: Path) -> None:
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        leader = await c.wait_leader()
        follower = next(nid for nid in c.ids if nid != leader)

        await c.stop_node(follower)
        for i in range(1, 6):
            code, _ = await c.put_kv(leader, f"k{i}", f"val{i}")
            assert code == 200

        await c.start_node(follower)
        for i in range(1, 6):
            await c.wait_key_on_all(f"k{i}", f"val{i}")
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_cluster_network_partition_minority_rejection_and_healing(tmp_path: Path) -> None:
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        old_leader = await c.wait_leader()
        others = [nid for nid in c.ids if nid != old_leader]

        assert (await c.put_kv(old_leader, "lin_key", "v1"))[0] == 200
        await c.wait_key_on_all("lin_key", "v1")

        # Partition old_leader on gRPC transport.
        for other in others:
            c.nodes[old_leader].transport.set_blocked(other, True)
            c.nodes[other].transport.set_blocked(old_leader, True)

        # Minority write must fail (non-200 or timeout).
        try:
            r_min = await c.client.put(
                f"http://{c.configs[old_leader].http_addr}/kv/minority_key",
                json={"value": "should_fail"},
                timeout=1.2,
            )
            assert r_min.status_code != 200
        except httpx.ReadTimeout:
            pass

        # Majority elects new leader and writes v2.
        deadline = time.monotonic() + 4.0
        new_leader = ""
        while time.monotonic() < deadline:
            for nid in others:
                ok, _, _ = await c.nodes[nid].rf.is_leader()
                if ok:
                    new_leader = nid
                    break
            if new_leader:
                break
            await asyncio.sleep(0.025)
        assert new_leader != ""

        assert (await c.put_kv(new_leader, "lin_key", "v2"))[0] == 200

        # Linearizable read on partitioned old_leader must NOT return stale "v1".
        try:
            r_stale = await c.client.get(
                f"http://{c.configs[old_leader].http_addr}/kv/lin_key",
                timeout=1.2,
            )
            assert r_stale.status_code != 200
        except httpx.ReadTimeout:
            pass

        # Heal partition and verify full convergence.
        for other in others:
            c.nodes[old_leader].transport.set_blocked(other, False)
            c.nodes[other].transport.set_blocked(old_leader, False)

        await c.wait_key_on_all("lin_key", "v2")
        code, body = await c.get_kv(old_leader, "minority_key", local=True)
        assert code == 404
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_cluster_snapshot_compaction_and_lagging_node_recovery(tmp_path: Path) -> None:
    c = E2ECluster(tmp_path, snapshot_threshold=8)
    await c.start_all()
    try:
        leader = await c.wait_leader()
        laggard = next(nid for nid in c.ids if nid != leader)

        await c.stop_node(laggard)
        for i in range(1, 21):
            code, _ = await c.put_kv(leader, f"snap:{i:02d}", f"val-{i:02d}")
            assert code == 200

        # Also test manual POST /cluster/snapshot.
        snap_resp = await c.client.post(
            f"http://{c.configs[leader].http_addr}/cluster/snapshot"
        )
        assert snap_resp.status_code == 200
        assert snap_resp.json()["snapshot_index"] >= 8

        await c.start_node(laggard)
        for i in range(1, 21):
            await c.wait_key_on_all(f"snap:{i:02d}", f"val-{i:02d}")
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_cluster_interrupted_snapshot_startup_recovery(tmp_path: Path) -> None:
    db_path = tmp_path / "interrupted_snap.db"
    store = await SQLiteStore.open(db_path, no_sync=True)
    await store.apply_kv_set(1, "k1", "stale-v1")
    await store.apply_kv_set(3, "k_old", "should-be-removed")
    await store.save_snapshot(
        Snapshot(
            last_included_index=25,
            last_included_term=4,
            data=b'{"k1":"snap-v2","k2":"recovered-from-snapshot"}',
        )
    )
    await store.close()

    reopened = await SQLiteStore.open(db_path, no_sync=True)
    try:
        apply_q: asyncio.Queue[ApplyMsg] = asyncio.Queue(maxsize=16)
        self_cfg = PeerConfig("node1", "127.0.0.1:0", "127.0.0.1:0")
        tr = GRPCTransport("node1", "127.0.0.1:0", [])
        rf = await Raft.create(Config(self=self_cfg), reopened, tr, apply_q)
        sm = await StateMachine.create(rf, reopened, apply_q, snapshot_threshold=0)
        assert await reopened.last_applied_kv() == 25
        assert await reopened.get_kv("k1") == ("snap-v2", True)
        assert await reopened.get_kv("k2") == ("recovered-from-snapshot", True)
        assert await reopened.get_kv("k_old") == ("", False)
        await sm.stop()
        await rf.stop()
        await tr.stop()
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_cluster_full_shutdown_restart_and_persistence(tmp_path: Path) -> None:
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        leader = await c.wait_leader()
        assert (await c.put_kv(leader, "persist:a", "alpha"))[0] == 200
        assert (await c.put_kv(leader, "persist:b", "beta"))[0] == 200
        await c.wait_key_on_all("persist:b", "beta")

        # Shut down all 3 nodes gracefully, then restart from SQLite WAL files.
        for nid in list(c.ids):
            await c.stop_node(nid)
        for nid in c.ids:
            await c.start_node(nid)

        new_leader = await c.wait_leader()
        assert (await c.get_kv(new_leader, "persist:a")) == (
            200,
            {"key": "persist:a", "value": "alpha"},
        )
        assert (await c.get_kv(new_leader, "persist:b")) == (
            200,
            {"key": "persist:b", "value": "beta"},
        )
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_cluster_concurrent_requests_and_simultaneous_leader_failover(
    tmp_path: Path,
) -> None:
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        _ = await c.wait_leader()
        acked: dict[str, str] = {}

        async def worker(wid: int) -> None:
            for s in range(5):
                key = f"conc:w{wid}:s{s}"
                val = f"v-{wid}-{s}"
                for attempt in range(20):
                    target = c.ids[(wid + attempt) % len(c.ids)]
                    if target not in c.nodes:
                        await asyncio.sleep(0.05)
                        continue
                    try:
                        code, _ = await c.put_kv(target, key, val)
                        if code == 200:
                            acked[key] = val
                            break
                    except Exception:
                        pass
                    await asyncio.sleep(0.06)

        workers = [asyncio.create_task(worker(w)) for w in range(6)]
        await asyncio.sleep(0.15)
        l_id = await c.wait_leader()
        await c.stop_node(l_id)
        await c.wait_leader()
        await c.start_node(l_id)

        await asyncio.gather(*workers)
        assert len(acked) == 30
        for k, v in acked.items():
            await c.wait_key_on_all(k, v)
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_cluster_no_blocking_io_stalls_under_load(tmp_path: Path) -> None:
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        leader = await c.wait_leader()
        max_jitter = 0.0
        stop = False

        async def probe() -> None:
            nonlocal max_jitter
            while not stop:
                t0 = time.perf_counter()
                await asyncio.sleep(0.01)
                jitter = (time.perf_counter() - t0) - 0.01
                if jitter > max_jitter:
                    max_jitter = jitter

        p_task = asyncio.create_task(probe())
        await asyncio.gather(
            *[c.put_kv(c.ids[i % 3], f"nb:{i}", f"val-{i}") for i in range(24)]
        )
        code, body = await c.get_kv(leader, "nb:23")
        assert code == 200 and body["value"] == "val-23"
        stop = True
        await p_task
        assert max_jitter < 0.10
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_grpc_transport_empty_host_bind() -> None:
    tr = GRPCTransport("node1", ":0", [])
    await tr.start()
    try:
        assert tr.addr.startswith("127.0.0.1:")
    finally:
        await tr.stop()


@pytest.mark.asyncio
async def test_state_machine_apply_transient_error_retries_and_succeeds(
    tmp_path: Path,
) -> None:
    c = E2ECluster(tmp_path, retry_backoffs=(0.01, 0.02, 0.04))
    await c.start_all()
    try:
        leader = await c.wait_leader()
        store = c.nodes[leader].store
        orig_set = store.apply_kv_set
        attempts = 0

        async def flaky_set(index: int, key: str, value: str) -> None:
            nonlocal attempts
            if key == "retry_k":
                attempts += 1
                if attempts <= 2:
                    raise sqlite3.OperationalError("database is locked")
            await orig_set(index, key, value)

        store.apply_kv_set = flaky_set  # type: ignore[method-assign]

        code, body = await c.put_kv(leader, "retry_k", "retry_v")
        assert code == 200
        assert body["value"] == "retry_v"
        assert attempts == 3
        await c.wait_key_on_all("retry_k", "retry_v")

        ready = await c.client.get(f"http://{c.configs[leader].http_addr}/ready")
        assert ready.status_code == 200
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_state_machine_apply_permanent_failure_stops_and_fails_ready(
    tmp_path: Path,
) -> None:
    c = E2ECluster(tmp_path, retry_backoffs=(0.01, 0.02))
    await c.start_all()
    try:
        leader = await c.wait_leader()
        follower = next(nid for nid in c.ids if nid != leader)
        assert (await c.put_kv(leader, "ok_before", "1"))[0] == 200
        await c.wait_key_on_all("ok_before", "1")

        # Inject a permanent storage failure on one follower and ensure it stops
        # before advancing past the failed committed index.
        f_node = c.nodes[follower]
        orig_set = f_node.store.apply_kv_set

        async def broken_set(index: int, key: str, value: str) -> None:
            if key == "perm_k":
                raise sqlite3.DatabaseError("database disk image is malformed")
            await orig_set(index, key, value)

        f_node.store.apply_kv_set = broken_set  # type: ignore[method-assign]

        # Cluster still has quorum (leader + other follower), so write commits.
        applied_before_perm = f_node.sm.applied_index
        assert (await c.put_kv(leader, "perm_k", "v_fail"))[0] == 200

        with pytest.raises(StateMachineApplyError):
            await f_node.sm.wait_applied(applied_before_perm + 1, timeout=3.0)
        assert f_node.sm.failure_reason is not None
        assert "permanent state machine apply failure" in f_node.sm.failure_reason

        ready = await c.client.get(f"http://{f_node.cfg.http_addr}/ready")
        assert ready.status_code == 503
        ready_body = ready.json()
        assert ready_body["ready"] is False
        assert "permanent state machine apply failure" in ready_body["reason"]

        applied_before_next = f_node.sm.applied_index

        # Subsequent committed entry must NEVER skip past the failed entry on that node.
        assert (await c.put_kv(leader, "never_skip", "v_next"))[0] == 200
        await asyncio.sleep(0.15)
        assert f_node.sm.applied_index == applied_before_next
        assert await f_node.store.get_kv("perm_k") == ("", False)
        assert await f_node.store.get_kv("never_skip") == ("", False)

        # wait_applied on the halted node must fail immediately with StateMachineApplyError.
        with pytest.raises(StateMachineApplyError):
            await f_node.sm.wait_applied(applied_before_next + 1, timeout=1.0)
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_grpc_large_snapshot_over_4mib_and_oversized_rejection(
    tmp_path: Path,
) -> None:
    max_msg = 8 * 1024 * 1024
    c = E2ECluster(tmp_path, max_grpc_msg_bytes=max_msg)
    await c.start_all()
    try:
        leader = await c.wait_leader()
        follower = next(nid for nid in c.ids if nid != leader)
        l_node = c.nodes[leader]

        # Test explicit rejection on both Raft.snapshot and gRPC send_install_snapshot.
        oversized = b"x" * max_msg
        with pytest.raises(ValueError, match="exceeds"):
            await l_node.rf.snapshot(0, oversized)
        with pytest.raises(ValueError, match="exceeds"):
            await l_node.transport.send_install_snapshot(
                follower,
                InstallSnapshotArgs(
                    term=1,
                    leader_id=leader,
                    last_included_index=1,
                    last_included_term=1,
                    data=oversized,
                ),
                1.0,
            )

        # Stop follower, write >4.5 MiB (exceeding gRPC's default 4 MiB frame limit),
        # compact into a snapshot on leader, then restart follower to test real gRPC transfer.
        await c.stop_node(follower)
        chunk = "A" * (100 * 1024)
        for i in range(48):
            code, _ = await c.put_kv(leader, f"big:{i:02d}", chunk)
            assert code == 200

        snap_resp = await c.client.post(f"http://{l_node.cfg.http_addr}/cluster/snapshot")
        assert snap_resp.status_code == 200
        assert snap_resp.json()["snapshot_index"] >= 48
        saved_snap = await l_node.store.load_snapshot()
        assert len(saved_snap.data) > 4 * 1024 * 1024

        await c.start_node(follower)
        await c.wait_key_on_all("big:00", chunk, timeout=8.0)
        await c.wait_key_on_all("big:47", chunk, timeout=8.0)
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_cors_disabled_by_default_explicit_origins_and_dashboard_xss(
    tmp_path: Path,
) -> None:
    # Default: wildcard CORS disabled.
    c1 = E2ECluster(tmp_path / "default")
    await c1.start_all()
    try:
        leader = await c1.wait_leader()
        r = await c1.client.get(
            f"http://{c1.configs[leader].http_addr}/cluster/status",
            headers={"Origin": "https://evil.example"},
        )
        assert r.status_code == 200
        assert "access-control-allow-origin" not in r.headers

        dash = await c1.client.get(f"http://{c1.configs[leader].http_addr}/dashboard")
        assert dash.status_code == 200
        assert "function escapeHtml(" in dash.text
        assert "escapeHtml(n.id)" in dash.text
    finally:
        await c1.shutdown_all()

    # Explicit CORS allow-list.
    c2 = E2ECluster(tmp_path / "explicit", cors_origins=["https://ui.example.com"])
    await c2.start_all()
    try:
        leader2 = await c2.wait_leader()
        allowed = await c2.client.get(
            f"http://{c2.configs[leader2].http_addr}/cluster/status",
            headers={"Origin": "https://ui.example.com"},
        )
        assert allowed.headers.get("access-control-allow-origin") == "https://ui.example.com"

        disallowed = await c2.client.get(
            f"http://{c2.configs[leader2].http_addr}/cluster/status",
            headers={"Origin": "https://evil.example"},
        )
        assert "access-control-allow-origin" not in disallowed.headers
    finally:
        await c2.shutdown_all()


@pytest.mark.asyncio
async def test_cluster_asymmetric_network_partition(tmp_path: Path) -> None:
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        old_leader = await c.wait_leader()
        f1, f2 = (nid for nid in c.ids if nid != old_leader)
        assert (await c.put_kv(old_leader, "asym", "v1"))[0] == 200
        await c.wait_key_on_all("asym", "v1")

        # Asymmetric link failure:
        # - old_leader <-> f1 blocked both ways
        # - old_leader -> f2 fails when f2 rejects inbound from old_leader (one-way)
        # - f1 <-> f2 remain connected and form a majority.
        c.nodes[old_leader].transport.set_blocked(f1, True)
        c.nodes[f1].transport.set_blocked(old_leader, True)
        c.nodes[f2].transport.set_blocked(old_leader, True)

        # Wait until f1 or f2 wins a majority election.
        deadline = time.monotonic() + 5.0
        new_leader = ""
        while time.monotonic() < deadline:
            for nid in (f1, f2):
                ok, _, _ = await c.nodes[nid].rf.is_leader()
                if ok:
                    new_leader = nid
                    break
            if new_leader:
                break
            await asyncio.sleep(0.025)
        assert new_leader in (f1, f2)

        assert (await c.put_kv(new_leader, "asym", "v2"))[0] == 200

        # Heal asymmetric blocks and verify full convergence.
        c.nodes[old_leader].transport.set_blocked(f1, False)
        c.nodes[f1].transport.set_blocked(old_leader, False)
        c.nodes[f2].transport.set_blocked(old_leader, False)
        await c.wait_key_on_all("asym", "v2", timeout=5.0)
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_leader_writes_rejected_before_propose_after_permanent_sm_failure(
    tmp_path: Path,
) -> None:
    c = E2ECluster(tmp_path, retry_backoffs=(0.01,))
    await c.start_all()
    try:
        leader = await c.wait_leader()
        l_node = c.nodes[leader]
        assert (await c.put_kv(leader, "seed", "1"))[0] == 200

        orig_set = l_node.store.apply_kv_set

        async def broken_set(index: int, key: str, value: str) -> None:
            if key == "boom":
                raise sqlite3.DatabaseError("simulated corruption on leader")
            await orig_set(index, key, value)

        l_node.store.apply_kv_set = broken_set  # type: ignore[method-assign]

        # First failing write trips permanent fail-stop and returns 503.
        code1, body1 = await c.put_kv(leader, "boom", "v")
        assert code1 == 503
        assert "permanent state machine apply failure" in str(body1["error"])
        assert l_node.sm.failure_reason is not None

        log_idx_after_failure = (await l_node.rf.status()).last_log_index

        # Subsequent write, delete, and linearizable read on failed leader MUST be rejected
        # BEFORE proposing to Raft, leaving last_log_index unchanged.
        code2, body2 = await c.put_kv(leader, "after_boom", "should_not_propose")
        assert code2 == 503
        assert "permanent state machine apply failure" in str(body2["error"])

        code_del, _ = await c.delete_kv(leader, "seed")
        assert code_del == 503

        code_get, _ = await c.get_kv(leader, "seed")
        assert code_get == 503

        assert (await l_node.rf.status()).last_log_index == log_idx_after_failure
    finally:
        await c.shutdown_all()


@pytest.mark.asyncio
async def test_kv_list_sqlite_pagination_and_bounds_validation(tmp_path: Path) -> None:
    c = E2ECluster(tmp_path)
    await c.start_all()
    try:
        leader = await c.wait_leader()
        follower = next(nid for nid in c.ids if nid != leader)
        for k in ["k4", "k2", "k5", "k1", "k3"]:
            assert (await c.put_kv(leader, k, f"val-{k}"))[0] == 200

        # Valid SQLite LIMIT/OFFSET pagination (also via follower forwarding).
        resp = await c.client.get(
            f"http://{c.configs[follower].http_addr}/kv?limit=2&offset=1"
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["keys"] == ["k2", "k3"]
        assert body["items"] == {"k2": "val-k2", "k3": "val-k3"}
        assert body["count"] == 2

        # Invalid bounds must return HTTP 400.
        for bad_qs in ("limit=-1", "offset=-1", "limit=10001", "limit=abc", "offset=xyz"):
            bad = await c.client.get(f"http://{c.configs[leader].http_addr}/kv?{bad_qs}")
            assert bad.status_code == 400, f"expected 400 for ?{bad_qs}, got {bad.status_code}"
    finally:
        await c.shutdown_all()
