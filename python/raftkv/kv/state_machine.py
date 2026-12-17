from __future__ import annotations

import asyncio
import json
import logging

from raftkv.raft.engine import Raft
from raftkv.raft.types import (
    ApplyMsg,
    CommandType,
    LogEntry,
    RaftTimeoutError,
    ShutdownError,
    Snapshot,
)
from raftkv.storage.sqlite_store import SQLiteStore


class StateMachine:
    """Consumes committed Raft ApplyMsg events and applies them deterministically
    in monotonic log-index order to SQLiteStore.
    """

    def __init__(
        self,
        rf: Raft,
        store: SQLiteStore,
        apply_ch: asyncio.Queue[ApplyMsg],
        *,
        snapshot_threshold: int = 500,
        logger: logging.Logger | None = None,
        applied_idx: int = 0,
        last_snapshot_index: int = 0,
    ) -> None:
        self._rf = rf
        self._store = store
        self._apply_ch = apply_ch
        self._snapshot_threshold = snapshot_threshold
        self._logger = logger or logging.getLogger("raftkv.kv")

        self._lock = asyncio.Lock()
        self._applied_idx = applied_idx
        self._last_snapshot_index = last_snapshot_index
        self._waiters: dict[int, list[asyncio.Future[None]]] = {}
        self._stop_event = asyncio.Event()
        self._stopped = False
        self._task: asyncio.Task[None] | None = None

    @classmethod
    async def create(
        cls,
        rf: Raft,
        store: SQLiteStore,
        apply_ch: asyncio.Queue[ApplyMsg],
        *,
        snapshot_threshold: int = 500,
        logger: logging.Logger | None = None,
    ) -> StateMachine:
        last_applied = await store.last_applied_kv()
        snap = await store.load_snapshot()

        # Interrupted snapshot recovery: if Raft persisted a snapshot before the node
        # crashed prior to restoring the KV table, apply it now on startup.
        if snap.last_included_index > last_applied:
            await store.restore_kv_snapshot(snap.last_included_index, snap.data)
            last_applied = snap.last_included_index

        return cls(
            rf,
            store,
            apply_ch,
            snapshot_threshold=snapshot_threshold,
            logger=logger,
            applied_idx=last_applied,
            last_snapshot_index=snap.last_included_index,
        )

    @property
    def applied_index(self) -> int:
        return self._applied_idx

    def start(self) -> None:
        if self._task is not None or self._stopped:
            return
        self._task = asyncio.create_task(self._run(), name="raftkv-state-machine")

    async def stop(self) -> None:
        async with self._lock:
            if self._stopped:
                return
            self._stopped = True
            self._stop_event.set()
            for futs in self._waiters.values():
                for fut in futs:
                    if not fut.done():
                        fut.set_exception(ShutdownError("state machine stopped"))
            self._waiters.clear()

        task = self._task
        self._task = None
        if task is not None:
            if not task.done():
                task.cancel()
            await asyncio.gather(task, return_exceptions=True)

    async def wait_applied(self, index: int, *, timeout: float | None = None) -> None:
        if index <= 0:
            return
        loop = asyncio.get_running_loop()
        async with self._lock:
            if self._stopped:
                raise ShutdownError("state machine stopped")
            if self._applied_idx >= index:
                return
            fut: asyncio.Future[None] = loop.create_future()
            self._waiters.setdefault(index, []).append(fut)

        try:
            if timeout is not None:
                await asyncio.wait_for(fut, timeout=timeout)
            else:
                await fut
        except TimeoutError as exc:
            await self._remove_waiter(index, fut)
            raise RaftTimeoutError("timed out waiting for state machine apply") from exc
        except asyncio.CancelledError:
            await self._remove_waiter(index, fut)
            raise

    async def _remove_waiter(self, index: int, fut: asyncio.Future[None]) -> None:
        async with self._lock:
            futs = self._waiters.get(index)
            if futs:
                remaining = [f for f in futs if f is not fut]
                if remaining:
                    self._waiters[index] = remaining
                else:
                    del self._waiters[index]

    async def _run(self) -> None:
        try:
            while not self._stopped:
                msg = await self._apply_ch.get()
                if msg.snapshot_valid and msg.snapshot is not None:
                    await self._apply_snapshot(msg.snapshot)
                elif msg.command_valid and msg.command is not None:
                    await self._apply_command(msg.command)
        except asyncio.CancelledError:
            return

    async def _apply_command(self, entry: LogEntry) -> None:
        if entry.index <= self._applied_idx:
            # Never move applied index backwards or re-apply stale indices.
            return

        try:
            if entry.type == CommandType.NOOP:
                await self._store.apply_kv_noop(entry.index)
            elif entry.type == CommandType.SET:
                payload = json.loads(entry.data.decode("utf-8"))
                await self._store.apply_kv_set(
                    entry.index, str(payload["key"]), str(payload.get("value", ""))
                )
            elif entry.type == CommandType.DELETE:
                payload = json.loads(entry.data.decode("utf-8"))
                await self._store.apply_kv_delete(entry.index, str(payload["key"]))
            else:
                await self._store.apply_kv_noop(entry.index)
        except Exception as exc:
            self._logger.error("failed to apply command index=%d: %s", entry.index, exc)
            return

        await self._mark_applied(entry.index)

        if (
            self._snapshot_threshold > 0
            and entry.index > self._last_snapshot_index
            and entry.index - self._last_snapshot_index >= self._snapshot_threshold
        ):
            await self._maybe_compact(entry.index)

    async def _apply_snapshot(self, snap: Snapshot) -> None:
        if snap.last_included_index <= self._applied_idx:
            return
        try:
            await self._store.restore_kv_snapshot(snap.last_included_index, snap.data)
        except Exception as exc:
            self._logger.error(
                "failed to restore snapshot index=%d: %s", snap.last_included_index, exc
            )
            return

        async with self._lock:
            if snap.last_included_index > self._last_snapshot_index:
                self._last_snapshot_index = snap.last_included_index
        await self._mark_applied(snap.last_included_index)

    async def _maybe_compact(self, up_to_index: int) -> None:
        try:
            applied, data = await self._store.dump_kv_snapshot()
            if applied == 0 or applied > up_to_index:
                applied = up_to_index
            await self._rf.snapshot(applied, data)
            async with self._lock:
                if applied > self._last_snapshot_index:
                    self._last_snapshot_index = applied
        except Exception as exc:
            self._logger.error("failed to compact log snapshot: %s", exc)

    async def _mark_applied(self, index: int) -> None:
        async with self._lock:
            if index > self._applied_idx:
                self._applied_idx = index
            resolved = [idx for idx in self._waiters if idx <= self._applied_idx]
            for idx in resolved:
                for fut in self._waiters.pop(idx):
                    if not fut.done():
                        fut.set_result(None)
