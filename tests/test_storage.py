from __future__ import annotations

import asyncio
import time
from pathlib import Path

import pytest

from raftkv.raft.types import CommandType, HardState, LogEntry, Snapshot
from raftkv.storage import SQLiteStore


@pytest.mark.asyncio
async def test_sqlite_store_wal_and_synchronous_full(tmp_path: Path) -> None:
    db_path = tmp_path / "durable.db"
    store = await SQLiteStore.open(db_path)
    try:
        pragmas = await store.pragma_info()
        assert pragmas["journal_mode"] == "wal"
        # SQLite PRAGMA synchronous=FULL reports 2, and fullfsync=ON reports 1.
        assert pragmas["synchronous"] == 2
        assert pragmas["fullfsync"] == 1
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_sqlite_store_hard_state_and_logs_persistence(tmp_path: Path) -> None:
    db_path = tmp_path / "node.db"
    store = await SQLiteStore.open(db_path)
    await store.save_hard_state(HardState(current_term=4, voted_for="node-2"))

    entries = [
        LogEntry(index=1, term=1, type=CommandType.NOOP),
        LogEntry(index=2, term=2, type=CommandType.SET, data=b'{"key":"a","value":"1"}'),
        LogEntry(index=3, term=4, type=CommandType.SET, data=b'{"key":"b","value":"2"}'),
    ]
    await store.append_logs(entries)
    await store.truncate_suffix(3)
    await store.close()

    reopened = await SQLiteStore.open(db_path)
    try:
        hs = await reopened.load_hard_state()
        assert hs.current_term == 4
        assert hs.voted_for == "node-2"

        logs = await reopened.load_logs()
        assert len(logs) == 2
        assert logs[0].index == 1 and logs[0].type == CommandType.NOOP
        assert logs[1].index == 2 and logs[1].term == 2
        assert logs[1].data == b'{"key":"a","value":"1"}'
    finally:
        await reopened.close()


@pytest.mark.asyncio
async def test_sqlite_store_snapshot_and_kv_state(tmp_path: Path) -> None:
    db_path = tmp_path / "snap.db"
    store = await SQLiteStore.open(db_path)
    try:
        await store.append_logs(
            [
                LogEntry(index=1, term=1, type=CommandType.SET),
                LogEntry(index=2, term=1, type=CommandType.SET),
                LogEntry(index=3, term=2, type=CommandType.SET),
            ]
        )

        await store.apply_kv_set(1, "user:1", "Abid")
        await store.apply_kv_set(2, "user:2", "Alice")
        # Idempotent replay of index 2 must not fail or regress.
        await store.apply_kv_set(2, "user:2", "Alice")
        await store.apply_kv_delete(3, "user:2")

        applied, snap_bytes = await store.dump_kv_snapshot()
        assert applied == 3

        await store.save_snapshot(
            Snapshot(last_included_index=2, last_included_term=1, data=snap_bytes)
        )

        logs = await store.load_logs()
        assert len(logs) == 1
        assert logs[0].index == 3

        snap = await store.load_snapshot()
        assert snap.last_included_index == 2
        assert snap.last_included_term == 1
        assert snap.data == snap_bytes
    finally:
        await store.close()

    # Verify snapshot restore on a fresh store.
    store2 = await SQLiteStore.open(tmp_path / "restore.db")
    try:
        await store2.restore_kv_snapshot(5, snap_bytes)
        val, ok = await store2.get_kv("user:1")
        assert ok is True
        assert val == "Abid"
        _, ok2 = await store2.get_kv("user:2")
        assert ok2 is False
        assert await store2.last_applied_kv() == 5
        assert await store2.key_count() == 1
        assert await store2.list_kv() == {"user:1": "Abid"}
    finally:
        await store2.close()


@pytest.mark.asyncio
async def test_sqlite_store_does_not_block_event_loop(tmp_path: Path) -> None:
    db_path = tmp_path / "nonblocking.db"
    store = await SQLiteStore.open(db_path)
    try:
        max_jitter = 0.0
        stop = False

        async def timer_probe() -> None:
            nonlocal max_jitter
            while not stop:
                t0 = time.perf_counter()
                await asyncio.sleep(0.01)
                jitter = (time.perf_counter() - t0) - 0.01
                if jitter > max_jitter:
                    max_jitter = jitter

        probe_task = asyncio.create_task(timer_probe())
        for i in range(1, 21):
            await store.append_logs(
                [LogEntry(index=i, term=1, type=CommandType.SET, data=b"payload")]
            )
            await store.apply_kv_set(i, f"k:{i}", f"v:{i}")

        stop = True
        await probe_task
        # Even while 40 synchronous=FULL fsync commits ran on the executor thread,
        # asyncio loop timer jitter must stay well below election timeout bounds.
        assert max_jitter < 0.05
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_sqlite_store_proto_imports_and_rollback(tmp_path: Path) -> None:
    from raftkv.proto import raft_pb2, raft_pb2_grpc

    assert raft_pb2.COMMAND_TYPE_SET == 2
    assert hasattr(raft_pb2_grpc, "RaftServiceServicer")

    store = await SQLiteStore.open(tmp_path / "rollback.db")
    try:
        await store.apply_kv_set(1, "keep", "yes")
        with pytest.raises(ValueError):
            await store.restore_kv_snapshot(2, b'["not-a-dict"]')

        val, ok = await store.get_kv("keep")
        assert ok is True and val == "yes"
        assert await store.last_applied_kv() == 1
    finally:
        await store.close()


@pytest.mark.asyncio
async def test_sqlite_store_list_kv_page(tmp_path: Path) -> None:
    store = await SQLiteStore.open(tmp_path / "page.db", no_sync=True)
    try:
        for idx, k in enumerate(["d", "b", "e", "a", "c"], start=1):
            await store.apply_kv_set(idx, k, f"val-{k}")

        page1 = await store.list_kv_page(limit=2, offset=1)
        assert list(page1.keys()) == ["b", "c"]
        assert page1 == {"b": "val-b", "c": "val-c"}

        empty_page = await store.list_kv_page(limit=2, offset=10)
        assert empty_page == {}

        with pytest.raises(ValueError):
            await store.list_kv_page(limit=-1, offset=0)
        with pytest.raises(ValueError):
            await store.list_kv_page(limit=1, offset=-1)
    finally:
        await store.close()
