from __future__ import annotations

import asyncio
import json
import sqlite3
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import TypeVar

from raftkv.raft.types import CommandType, HardState, LogEntry, Snapshot

T = TypeVar("T")

_KEY_HARD_STATE = "hard_state"
_KEY_SNAPSHOT_META = "snapshot_meta"
_KEY_SNAPSHOT_DATA = "snapshot_data"
_KEY_LAST_APPLIED = "last_applied"


class SQLiteStore:
    """Durable ACID SQLite storage for Raft metadata, log entries, snapshots, and KV state.

    All sqlite3 calls are serialized onto a dedicated single-thread executor via
    ``loop.run_in_executor`` so synchronous disk ``fsync`` operations never block
    the ``asyncio`` event loop while guaranteeing thread affinity and zero lock contention.
    """

    def __init__(self, db_path: str | Path, *, no_sync: bool = False) -> None:
        self.db_path = Path(db_path)
        self.no_sync = no_sync
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="raftkv-sqlite")
        self._conn: sqlite3.Connection | None = None
        self._closed = False

    @classmethod
    async def open(cls, db_path: str | Path, *, no_sync: bool = False) -> SQLiteStore:
        store = cls(db_path, no_sync=no_sync)
        await store._run(store._open_sync)
        return store

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            await self._run_unconditional(self._close_sync)
        finally:
            self._executor.shutdown(wait=True)

    async def _run(self, fn: Callable[..., T], *args: object) -> T:
        if self._closed:
            raise RuntimeError("sqlite store is closed")
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    async def _run_unconditional(self, fn: Callable[..., T], *args: object) -> T:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, fn, *args)

    def _require_conn(self) -> sqlite3.Connection:
        if self._conn is None:
            raise RuntimeError("sqlite store is not open")
        return self._conn

    @contextmanager
    def _write_tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._require_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            yield conn
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    @contextmanager
    def _read_tx(self) -> Iterator[sqlite3.Connection]:
        conn = self._require_conn()
        conn.execute("BEGIN")
        try:
            yield conn
        finally:
            conn.execute("COMMIT")

    def _open_sync(self) -> None:
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        conn = sqlite3.connect(
            str(self.db_path),
            timeout=5.0,
            isolation_level=None,
            check_same_thread=True,
        )
        conn.execute("PRAGMA journal_mode=WAL")
        if self.no_sync:
            conn.execute("PRAGMA synchronous=OFF")
        else:
            conn.execute("PRAGMA synchronous=FULL")
            conn.execute("PRAGMA fullfsync=ON")
        conn.execute("PRAGMA busy_timeout=5000")
        conn.execute("PRAGMA temp_store=MEMORY")

        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS raft_meta (
                    key TEXT PRIMARY KEY,
                    value BLOB NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS raft_log (
                    idx INTEGER PRIMARY KEY,
                    term INTEGER NOT NULL,
                    cmd_type INTEGER NOT NULL,
                    data BLOB NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS kv (
                    k TEXT PRIMARY KEY,
                    v TEXT NOT NULL
                )
                """
            )
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS kv_meta (
                    key TEXT PRIMARY KEY,
                    value INTEGER NOT NULL
                )
                """
            )
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            conn.close()
            raise

        self._conn = conn

    def _close_sync(self) -> None:
        if self._conn is not None:
            try:
                self._conn.execute("PRAGMA wal_checkpoint(TRUNCATE)")
            except sqlite3.Error:
                pass
            self._conn.close()
            self._conn = None

    async def pragma_info(self) -> dict[str, object]:
        return await self._run(self._pragma_info_sync)

    def _pragma_info_sync(self) -> dict[str, object]:
        conn = self._require_conn()
        jm = conn.execute("PRAGMA journal_mode").fetchone()[0]
        sync_val = conn.execute("PRAGMA synchronous").fetchone()[0]
        fullfsync_val = conn.execute("PRAGMA fullfsync").fetchone()[0]
        return {
            "journal_mode": str(jm).lower(),
            "synchronous": int(sync_val),
            "fullfsync": int(fullfsync_val),
        }

    # --- Raft Storage interface ---

    async def load_hard_state(self) -> HardState:
        return await self._run(self._load_hard_state_sync)

    def _load_hard_state_sync(self) -> HardState:
        with self._read_tx() as conn:
            row = conn.execute(
                "SELECT value FROM raft_meta WHERE key = ?", (_KEY_HARD_STATE,)
            ).fetchone()
            if row is None:
                return HardState()
            payload = json.loads(bytes(row[0]).decode("utf-8"))
            return HardState(
                current_term=int(payload.get("current_term", 0)),
                voted_for=str(payload.get("voted_for", "")),
            )

    async def save_hard_state(self, hs: HardState) -> None:
        await self._run(self._save_hard_state_sync, hs)

    def _save_hard_state_sync(self, hs: HardState) -> None:
        raw = json.dumps(
            {"current_term": hs.current_term, "voted_for": hs.voted_for}
        ).encode("utf-8")
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO raft_meta (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (_KEY_HARD_STATE, sqlite3.Binary(raw)),
            )

    async def load_logs(self) -> list[LogEntry]:
        return await self._run(self._load_logs_sync)

    def _load_logs_sync(self) -> list[LogEntry]:
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT idx, term, cmd_type, data FROM raft_log ORDER BY idx ASC"
            ).fetchall()
            return [
                LogEntry(
                    index=int(r[0]),
                    term=int(r[1]),
                    type=CommandType(int(r[2])),
                    data=bytes(r[3]),
                )
                for r in rows
            ]

    async def append_logs(self, entries: list[LogEntry]) -> None:
        if not entries:
            return
        await self._run(self._append_logs_sync, entries)

    def _append_logs_sync(self, entries: list[LogEntry]) -> None:
        rows = [
            (e.index, e.term, int(e.type), sqlite3.Binary(e.data))
            for e in entries
        ]
        with self._write_tx() as conn:
            conn.executemany(
                """
                INSERT INTO raft_log (idx, term, cmd_type, data) VALUES (?, ?, ?, ?)
                ON CONFLICT(idx) DO UPDATE SET
                    term = excluded.term,
                    cmd_type = excluded.cmd_type,
                    data = excluded.data
                """,
                rows,
            )

    async def truncate_suffix(self, from_index: int) -> None:
        await self._run(self._truncate_suffix_sync, from_index)

    def _truncate_suffix_sync(self, from_index: int) -> None:
        with self._write_tx() as conn:
            conn.execute("DELETE FROM raft_log WHERE idx >= ?", (from_index,))

    async def compact_prefix(self, up_to_index: int) -> None:
        await self._run(self._compact_prefix_sync, up_to_index)

    def _compact_prefix_sync(self, up_to_index: int) -> None:
        with self._write_tx() as conn:
            conn.execute("DELETE FROM raft_log WHERE idx <= ?", (up_to_index,))

    async def load_snapshot(self) -> Snapshot:
        return await self._run(self._load_snapshot_sync)

    def _load_snapshot_sync(self) -> Snapshot:
        with self._read_tx() as conn:
            meta_row = conn.execute(
                "SELECT value FROM raft_meta WHERE key = ?", (_KEY_SNAPSHOT_META,)
            ).fetchone()
            if meta_row is None:
                return Snapshot()
            meta = json.loads(bytes(meta_row[0]).decode("utf-8"))
            data_row = conn.execute(
                "SELECT value FROM raft_meta WHERE key = ?", (_KEY_SNAPSHOT_DATA,)
            ).fetchone()
            data = bytes(data_row[0]) if data_row is not None else b""
            return Snapshot(
                last_included_index=int(meta.get("last_included_index", 0)),
                last_included_term=int(meta.get("last_included_term", 0)),
                data=data,
            )

    async def save_snapshot(self, snap: Snapshot) -> None:
        await self._run(self._save_snapshot_sync, snap)

    def _save_snapshot_sync(self, snap: Snapshot) -> None:
        meta_raw = json.dumps(
            {
                "last_included_index": snap.last_included_index,
                "last_included_term": snap.last_included_term,
            }
        ).encode("utf-8")
        with self._write_tx() as conn:
            conn.execute(
                """
                INSERT INTO raft_meta (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (_KEY_SNAPSHOT_META, sqlite3.Binary(meta_raw)),
            )
            conn.execute(
                """
                INSERT INTO raft_meta (key, value) VALUES (?, ?)
                ON CONFLICT(key) DO UPDATE SET value = excluded.value
                """,
                (_KEY_SNAPSHOT_DATA, sqlite3.Binary(snap.data)),
            )
            conn.execute(
                "DELETE FROM raft_log WHERE idx <= ?",
                (snap.last_included_index,),
            )

    # --- KV State Machine operations ---

    async def last_applied_kv(self) -> int:
        return await self._run(self._last_applied_kv_sync)

    def _last_applied_kv_sync(self) -> int:
        with self._read_tx() as conn:
            return self._read_last_applied_tx(conn)

    @staticmethod
    def _read_last_applied_tx(conn: sqlite3.Connection) -> int:
        row = conn.execute(
            "SELECT value FROM kv_meta WHERE key = ?", (_KEY_LAST_APPLIED,)
        ).fetchone()
        return int(row[0]) if row is not None else 0

    @staticmethod
    def _write_last_applied_tx(conn: sqlite3.Connection, index: int) -> None:
        conn.execute(
            """
            INSERT INTO kv_meta (key, value) VALUES (?, ?)
            ON CONFLICT(key) DO UPDATE SET value = excluded.value
            """,
            (_KEY_LAST_APPLIED, index),
        )

    async def apply_kv_set(self, index: int, key: str, value: str) -> None:
        await self._run(self._apply_kv_set_sync, index, key, value)

    def _apply_kv_set_sync(self, index: int, key: str, value: str) -> None:
        with self._write_tx() as conn:
            if index <= self._read_last_applied_tx(conn):
                return
            conn.execute(
                """
                INSERT INTO kv (k, v) VALUES (?, ?)
                ON CONFLICT(k) DO UPDATE SET v = excluded.v
                """,
                (key, value),
            )
            self._write_last_applied_tx(conn, index)

    async def apply_kv_delete(self, index: int, key: str) -> None:
        await self._run(self._apply_kv_delete_sync, index, key)

    def _apply_kv_delete_sync(self, index: int, key: str) -> None:
        with self._write_tx() as conn:
            if index <= self._read_last_applied_tx(conn):
                return
            conn.execute("DELETE FROM kv WHERE k = ?", (key,))
            self._write_last_applied_tx(conn, index)

    async def apply_kv_noop(self, index: int) -> None:
        await self._run(self._apply_kv_noop_sync, index)

    def _apply_kv_noop_sync(self, index: int) -> None:
        with self._write_tx() as conn:
            if index <= self._read_last_applied_tx(conn):
                return
            self._write_last_applied_tx(conn, index)

    async def dump_kv_snapshot(self) -> tuple[int, bytes]:
        return await self._run(self._dump_kv_snapshot_sync)

    def _dump_kv_snapshot_sync(self) -> tuple[int, bytes]:
        with self._read_tx() as conn:
            applied = self._read_last_applied_tx(conn)
            rows = conn.execute("SELECT k, v FROM kv ORDER BY k ASC").fetchall()
            kv_map = {str(r[0]): str(r[1]) for r in rows}
            raw = json.dumps(kv_map, separators=(",", ":")).encode("utf-8")
            return applied, raw

    async def restore_kv_snapshot(self, index: int, data: bytes) -> None:
        await self._run(self._restore_kv_snapshot_sync, index, data)

    def _restore_kv_snapshot_sync(self, index: int, data: bytes) -> None:
        kv_map: dict[str, str] = {}
        if data:
            parsed = json.loads(data.decode("utf-8"))
            if not isinstance(parsed, dict):
                raise ValueError("kv snapshot payload must be a JSON object")
            kv_map = {str(k): str(v) for k, v in parsed.items()}

        with self._write_tx() as conn:
            if index <= self._read_last_applied_tx(conn):
                return
            conn.execute("DELETE FROM kv")
            if kv_map:
                conn.executemany(
                    "INSERT INTO kv (k, v) VALUES (?, ?)",
                    list(kv_map.items()),
                )
            self._write_last_applied_tx(conn, index)

    async def get_kv(self, key: str) -> tuple[str, bool]:
        return await self._run(self._get_kv_sync, key)

    def _get_kv_sync(self, key: str) -> tuple[str, bool]:
        with self._read_tx() as conn:
            row = conn.execute("SELECT v FROM kv WHERE k = ?", (key,)).fetchone()
            if row is None:
                return "", False
            return str(row[0]), True

    async def list_kv(self) -> dict[str, str]:
        return await self._run(self._list_kv_sync)

    def _list_kv_sync(self) -> dict[str, str]:
        with self._read_tx() as conn:
            rows = conn.execute("SELECT k, v FROM kv ORDER BY k ASC").fetchall()
            return {str(r[0]): str(r[1]) for r in rows}

    async def list_kv_page(self, *, limit: int, offset: int = 0) -> dict[str, str]:
        if limit < 0:
            raise ValueError("limit must be non-negative")
        if offset < 0:
            raise ValueError("offset must be non-negative")
        return await self._run(self._list_kv_page_sync, limit, offset)

    def _list_kv_page_sync(self, limit: int, offset: int) -> dict[str, str]:
        with self._read_tx() as conn:
            rows = conn.execute(
                "SELECT k, v FROM kv ORDER BY k ASC LIMIT ? OFFSET ?",
                (limit, offset),
            ).fetchall()
            return {str(r[0]): str(r[1]) for r in rows}

    async def key_count(self) -> int:
        return await self._run(self._key_count_sync)

    def _key_count_sync(self) -> int:
        with self._read_tx() as conn:
            row = conn.execute("SELECT COUNT(*) FROM kv").fetchone()
            return int(row[0]) if row is not None else 0
