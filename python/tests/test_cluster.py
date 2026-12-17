from __future__ import annotations

import asyncio
import socket
import time
from dataclasses import dataclass
from pathlib import Path

import httpx
import pytest

from raftkv.kv import KVServer, StateMachine
from raftkv.raft import ApplyMsg, Config, PeerConfig, Raft, Snapshot
from raftkv.storage import SQLiteStore
from raftkv.transport import GRPCTransport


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
    def __init__(self, tmp_dir: Path, *, snapshot_threshold: int = 0) -> None:
        self.ids = ["node1", "node2", "node3"]
        self.configs = {
            nid: PeerConfig(id=nid, raft_addr=_free_addr(), http_addr=_free_addr())
            for nid in self.ids
        }
        self.db_paths = {nid: tmp_dir / f"{nid}.db" for nid in self.ids}
        self.nodes: dict[str, ClusterNode] = {}
        self.snapshot_threshold = snapshot_threshold
        self.client = httpx.AsyncClient(timeout=httpx.Timeout(6.0))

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
        transport = GRPCTransport(nid, self_cfg.raft_addr, peers)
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
            ),
            store,
            transport,
            apply_q,
        )
        transport.set_handler(rf)
        sm = await StateMachine.create(
            rf, store, apply_q, snapshot_threshold=self.snapshot_threshold
        )
        srv = KVServer(self_cfg, peers, rf, sm, store, transport)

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
