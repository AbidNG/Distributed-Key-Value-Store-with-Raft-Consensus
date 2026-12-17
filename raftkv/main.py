from __future__ import annotations

import argparse
import asyncio
import logging
import os
import signal
import sys
from pathlib import Path

from raftkv.kv import KVServer, StateMachine
from raftkv.raft import ApplyMsg, Config, PeerConfig, Raft
from raftkv.storage import SQLiteStore
from raftkv.transport import GRPCTransport
from raftkv.transport.grpc_transport import (
    _SNAPSHOT_HEADER_RESERVE_BYTES,
    DEFAULT_MAX_GRPC_MSG_BYTES,
)


def _env_str(key: str, default: str) -> str:
    return os.environ.get(key) or default


def _env_int(key: str, default: int) -> int:
    raw = os.environ.get(key, "")
    try:
        return int(raw) if raw else default
    except ValueError:
        return default


def _env_float(key: str, default: float) -> float:
    raw = os.environ.get(key, "")
    try:
        return float(raw) if raw else default
    except ValueError:
        return default


def _env_bool(key: str, default: bool) -> bool:
    raw = os.environ.get(key, "").strip().lower()
    if raw in ("1", "true", "yes"):
        return True
    if raw in ("0", "false", "no"):
        return False
    return default


def _normalize_addr(addr: str) -> str:
    return f"localhost{addr}" if addr.startswith(":") else addr


def parse_cluster_peers(
    self_id: str, default_raft: str, default_http: str, spec: str
) -> tuple[PeerConfig, list[PeerConfig]]:
    self_cfg = PeerConfig(
        id=self_id,
        raft_addr=_normalize_addr(default_raft),
        http_addr=_normalize_addr(default_http),
    )
    if not spec.strip():
        return self_cfg, []

    remotes: list[PeerConfig] = []
    for raw in spec.split(","):
        part = raw.strip()
        if not part:
            continue
        if "=" not in part:
            raise ValueError(f"expected id=raftAddr|httpAddr, got {part!r}")
        pid, rest = part.split("=", 1)
        pid = pid.strip()
        addrs = rest.split("|")
        if len(addrs) != 2 or not addrs[0].strip() or not addrs[1].strip():
            raise ValueError(f"expected raftAddr|httpAddr for {pid!r}, got {rest!r}")
        peer = PeerConfig(id=pid, raft_addr=addrs[0].strip(), http_addr=addrs[1].strip())
        if pid == self_id:
            self_cfg = peer
        else:
            remotes.append(peer)
    return self_cfg, remotes


def _configure_logging(level_name: str, node_id: str) -> logging.Logger:
    level = getattr(logging, level_name.upper(), logging.INFO)
    logging.basicConfig(
        level=level,
        format=f"%(asctime)s %(levelname)s [node={node_id}] %(name)s: %(message)s",
        stream=sys.stdout,
    )
    return logging.getLogger("raftkv")


async def _run_node(args: argparse.Namespace) -> None:
    logger = _configure_logging(args.log_level, args.id)
    self_cfg, remote_peers = parse_cluster_peers(
        args.id, args.raft_addr, args.http_addr, args.peers
    )

    data_dir = Path(args.data_dir) if args.data_dir else Path("data") / args.id
    db_path = data_dir / "raftkv.db"

    store = await SQLiteStore.open(db_path, no_sync=args.no_sync)
    transport = GRPCTransport(
        args.id,
        args.raft_addr,
        remote_peers,
        max_message_bytes=args.max_grpc_msg_bytes,
        logger=logger,
    )
    apply_ch: asyncio.Queue[ApplyMsg] = asyncio.Queue(maxsize=256)

    max_snapshot_bytes = max(1, args.max_grpc_msg_bytes - _SNAPSHOT_HEADER_RESERVE_BYTES)
    rf = await Raft.create(
        Config(
            self=self_cfg,
            peers=remote_peers,
            election_timeout_min=args.election_min,
            election_timeout_max=args.election_max,
            heartbeat_interval=args.heartbeat,
            snapshot_threshold=args.snapshot_threshold,
            max_snapshot_bytes=max_snapshot_bytes,
            logger=logger,
        ),
        store,
        transport,
        apply_ch,
    )
    transport.set_handler(rf)

    sm = await StateMachine.create(
        rf,
        store,
        apply_ch,
        snapshot_threshold=args.snapshot_threshold,
        logger=logger,
    )
    cors_origins = [o.strip() for o in args.cors_origins.split(",") if o.strip()]
    srv = KVServer(
        self_cfg,
        remote_peers,
        rf,
        sm,
        store,
        transport,
        cors_origins=cors_origins,
        logger=logger,
    )

    await transport.start()
    sm.start()
    rf.start()
    await srv.start(args.http_addr)

    logger.info(
        "raftkv python node started http=%s raft=%s peers=%d db=%s",
        srv.addr,
        transport.addr,
        len(remote_peers),
        db_path,
    )

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop_event.set)

    await stop_event.wait()
    logger.info("shutting down gracefully")

    await srv.stop()
    await rf.stop()
    await sm.stop()
    await transport.stop()
    await store.close()
    logger.info("node stopped cleanly")


def main() -> None:
    parser = argparse.ArgumentParser(description="RaftKV Python Distributed Key-Value Node")
    parser.add_argument("--id", default=_env_str("RAFT_NODE_ID", "node1"))
    parser.add_argument("--http-addr", default=_env_str("HTTP_ADDR", ":8081"))
    parser.add_argument("--raft-addr", default=_env_str("RAFT_ADDR", ":9081"))
    parser.add_argument("--peers", default=_env_str("RAFT_PEERS", ""))
    parser.add_argument("--data-dir", default=_env_str("DATA_DIR", ""))
    parser.add_argument(
        "--snapshot-threshold",
        type=int,
        default=_env_int("SNAPSHOT_THRESHOLD", 500),
    )
    parser.add_argument(
        "--election-min",
        type=float,
        default=_env_float("ELECTION_TIMEOUT_MIN", 0.300),
    )
    parser.add_argument(
        "--election-max",
        type=float,
        default=_env_float("ELECTION_TIMEOUT_MAX", 0.600),
    )
    parser.add_argument(
        "--heartbeat",
        type=float,
        default=_env_float("HEARTBEAT_INTERVAL", 0.100),
    )
    parser.add_argument(
        "--max-grpc-msg-bytes",
        type=int,
        default=_env_int("MAX_GRPC_MSG_BYTES", DEFAULT_MAX_GRPC_MSG_BYTES),
    )
    parser.add_argument("--cors-origins", default=_env_str("CORS_ORIGINS", ""))
    parser.add_argument("--log-level", default=_env_str("LOG_LEVEL", "info"))
    parser.add_argument(
        "--no-sync",
        action="store_true",
        default=_env_bool("SQLITE_NO_SYNC", False),
    )
    args = parser.parse_args()
    asyncio.run(_run_node(args))


if __name__ == "__main__":
    main()
