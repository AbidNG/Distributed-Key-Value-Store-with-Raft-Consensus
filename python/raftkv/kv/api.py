from __future__ import annotations

import asyncio
import json
import logging
import socket
import time

import httpx
import uvicorn
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import ValidationError

from raftkv.raft.engine import Raft
from raftkv.raft.types import (
    CommandType,
    LeadershipLostError,
    NotLeaderError,
    PeerConfig,
    RaftTimeoutError,
    Role,
    ShutdownError,
    StateMachineApplyError,
)
from raftkv.storage.sqlite_store import SQLiteStore
from raftkv.transport.grpc_transport import GRPCTransport

from .dashboard import DASHBOARD_HTML
from .metrics import MetricsCollector
from .models import (
    ClusterLeaderResponse,
    ClusterNodesResponse,
    ClusterStatusResponse,
    DeleteResponse,
    ErrorResponse,
    GetResponse,
    HealthResponse,
    ListResponse,
    NodeInfo,
    PeerReplicationInfo,
    PutRequest,
    PutResponse,
    ReadyResponse,
    SnapshotResponse,
)
from .state_machine import StateMachine

_MAX_KV_LIST_LIMIT = 10_000


class KVServer:
    """FastAPI HTTP REST server wired to Raft consensus, StateMachine, and SQLiteStore."""

    def __init__(
        self,
        self_cfg: PeerConfig,
        peers: list[PeerConfig],
        rf: Raft,
        sm: StateMachine,
        store: SQLiteStore,
        transport: GRPCTransport,
        *,
        cors_origins: list[str] | None = None,
        logger: logging.Logger | None = None,
    ) -> None:
        self._self = self_cfg
        self._peers = list(peers)
        self._peer_http: dict[str, str] = {self_cfg.id: self_cfg.http_addr}
        for p in peers:
            self._peer_http[p.id] = p.http_addr

        self._rf = rf
        self._sm = sm
        self._store = store
        self._transport = transport
        self._cors_origins = [o.strip() for o in (cors_origins or []) if o.strip()]
        self._logger = logger or logging.getLogger("raftkv.http")
        self.metrics = MetricsCollector(self_cfg.id)

        self._http_client = httpx.AsyncClient(
            timeout=httpx.Timeout(11.0),
            limits=httpx.Limits(
                max_connections=128,
                max_keepalive_connections=64,
                keepalive_expiry=30.0,
            ),
        )

        self._server: uvicorn.Server | None = None
        self._serve_task: asyncio.Task[None] | None = None
        self._socket: socket.socket | None = None
        self._bound_addr: str = self_cfg.http_addr
        self._stopped = False

        self.app = self._build_app()

    @property
    def addr(self) -> str:
        return self._bound_addr

    def _build_app(self) -> FastAPI:
        app = FastAPI(title="RaftKV Python", version="1.0.0")
        if self._cors_origins:
            app.add_middleware(
                CORSMiddleware,
                allow_origins=self._cors_origins,
                allow_methods=["GET", "PUT", "POST", "DELETE", "OPTIONS"],
                allow_headers=["Content-Type"],
            )

        @app.exception_handler(RequestValidationError)
        async def _validation_handler(
            _request: Request, exc: RequestValidationError
        ) -> JSONResponse:
            self.metrics.inc_failed()
            return JSONResponse(
                status_code=400,
                content=ErrorResponse(
                    error="invalid request payload", detail=str(exc)
                ).model_dump(exclude_none=True),
            )

        @app.exception_handler(HTTPException)
        async def _http_exc_handler(_request: Request, exc: HTTPException) -> JSONResponse:
            detail = exc.detail if isinstance(exc.detail, str) else str(exc.detail)
            return JSONResponse(
                status_code=exc.status_code,
                content=ErrorResponse(error=detail).model_dump(exclude_none=True),
            )

        @app.get("/", response_class=HTMLResponse)
        async def root() -> HTMLResponse:
            return HTMLResponse(content=DASHBOARD_HTML)

        @app.get("/dashboard", response_class=HTMLResponse)
        async def dashboard() -> HTMLResponse:
            return HTMLResponse(content=DASHBOARD_HTML)

        @app.get("/health", response_model=HealthResponse)
        async def health() -> HealthResponse:
            st = await self._rf.status()
            return HealthResponse(
                status="ok",
                node_id=st.id,
                role=st.role,
                term=st.term,
                leader_id=st.leader_id,
            )

        @app.get("/ready", response_model=ReadyResponse)
        async def ready() -> Response:
            if self._stopped:
                body = ReadyResponse(
                    ready=False,
                    node_id=self._self.id,
                    role="Stopped",
                    term=0,
                    leader_id="",
                    reason="node is shutting down",
                )
                return JSONResponse(status_code=503, content=body.model_dump())

            st = await self._rf.status()
            if (sm_err := self._sm.failure_reason) is not None:
                body = ReadyResponse(
                    ready=False,
                    node_id=st.id,
                    role=st.role,
                    term=st.term,
                    leader_id=st.leader_id,
                    reason=sm_err,
                )
                return JSONResponse(status_code=503, content=body.model_dump())

            if not st.leader_id:
                body = ReadyResponse(
                    ready=False,
                    node_id=st.id,
                    role=st.role,
                    term=st.term,
                    leader_id="",
                    reason="no leader currently elected",
                )
                return JSONResponse(status_code=503, content=body.model_dump())

            body = ReadyResponse(
                ready=True,
                node_id=st.id,
                role=st.role,
                term=st.term,
                leader_id=st.leader_id,
            )
            return JSONResponse(status_code=200, content=body.model_dump())

        @app.get("/metrics")
        async def metrics() -> Response:
            payload, content_type = await self.metrics.render_prometheus(
                self._rf, self._store, self._transport
            )
            return Response(content=payload, media_type=content_type)

        @app.get("/kv", response_model=ListResponse)
        async def list_kv_root(request: Request) -> Response:
            return await self._handle_list_kv(request)

        @app.get("/kv/{key:path}")
        async def get_kv(key: str, request: Request) -> Response:
            if key == "":
                return await self._handle_list_kv(request)
            return await self._handle_get_kv(request, key)

        @app.put("/kv/{key:path}", response_model=PutResponse)
        @app.post("/kv/{key:path}", response_model=PutResponse)
        async def put_kv(key: str, request: Request) -> Response:
            if key == "":
                self.metrics.inc_failed()
                return self._error_json(400, "key must not be empty")
            return await self._handle_put_kv(request, key)

        @app.delete("/kv/{key:path}", response_model=DeleteResponse)
        async def delete_kv(key: str, request: Request) -> Response:
            if key == "":
                self.metrics.inc_failed()
                return self._error_json(400, "key must not be empty")
            return await self._handle_delete_kv(request, key)

        @app.post("/cluster/snapshot", response_model=SnapshotResponse)
        async def trigger_snapshot() -> Response:
            try:
                applied, data = await self._store.dump_kv_snapshot()
                await self._rf.snapshot(applied, data)
                st = await self._rf.status()
                return JSONResponse(
                    status_code=200,
                    content=SnapshotResponse(
                        snapshot_index=st.snapshot_index,
                        snapshot_term=st.snapshot_term,
                    ).model_dump(),
                )
            except ValueError as exc:
                return self._error_json(413, str(exc))
            except Exception as exc:
                return self._error_json(500, str(exc))

        @app.get("/cluster/node", response_model=NodeInfo)
        async def cluster_node() -> NodeInfo:
            return await self._build_local_node_info()

        @app.get("/cluster/nodes", response_model=ClusterNodesResponse)
        async def cluster_nodes() -> ClusterNodesResponse:
            nodes = await self._gather_all_nodes()
            return ClusterNodesResponse(total_nodes=len(nodes), nodes=nodes)

        @app.get("/cluster/leader", response_model=ClusterLeaderResponse)
        async def cluster_leader() -> Response:
            st = await self._rf.status()
            leader_id = st.leader_id
            term = st.term
            if not leader_id:
                for n in await self._gather_all_nodes():
                    if n.online and n.status == Role.LEADER.label and n.term >= term:
                        leader_id = n.id
                        term = n.term

            if not leader_id:
                return JSONResponse(
                    status_code=503,
                    content={"error": "no leader currently elected", "term": term},
                )

            http_addr = self._peer_http.get(leader_id, "")
            raft_addr = self._self.raft_addr if leader_id == self._self.id else ""
            if not raft_addr:
                for p in self._peers:
                    if p.id == leader_id:
                        raft_addr = p.raft_addr
                        break

            return JSONResponse(
                status_code=200,
                content=ClusterLeaderResponse(
                    leader_id=leader_id,
                    http_addr=http_addr,
                    raft_addr=raft_addr,
                    term=term,
                ).model_dump(),
            )

        @app.get("/cluster/status", response_model=ClusterStatusResponse)
        async def cluster_status() -> ClusterStatusResponse:
            nodes = await self._gather_all_nodes()
            local = await self._rf.status()

            online_count = 0
            current_leader = local.leader_id
            total_writes = 0
            total_failed = 0
            highest_term = local.term

            for n in nodes:
                if n.online:
                    online_count += 1
                    total_writes += n.successful_writes
                    total_failed += n.failed_requests
                    if n.term > highest_term:
                        highest_term = n.term
                    if n.status == Role.LEADER.label:
                        current_leader = n.id

            majority = len(nodes) // 2 + 1
            health = "unhealthy"
            if current_leader and online_count >= majority:
                health = "healthy" if online_count == len(nodes) else "degraded"

            key_count = await self._store.key_count()
            return ClusterStatusResponse(
                cluster_health=health,
                total_nodes=len(nodes),
                online_nodes=online_count,
                quorum_size=majority,
                current_leader=current_leader,
                node_id=local.id,
                role=local.role,
                term=highest_term,
                commit_index=local.commit_index,
                last_applied=local.last_applied,
                last_log_index=local.last_log_index,
                snapshot_index=local.snapshot_index,
                total_keys=key_count,
                successful_writes=total_writes,
                failed_requests=total_failed,
                nodes=nodes,
            )

        return app

    async def start(self, listen_addr: str) -> None:
        if self._server is not None:
            return
        self._stopped = False

        if ":" in listen_addr:
            host, port_str = listen_addr.rsplit(":", 1)
            port = int(port_str)
        else:
            host, port = "127.0.0.1", int(listen_addr)
        if not host:
            host = "0.0.0.0"

        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind((host, port))
        sock.listen(128)
        sock.setblocking(False)

        actual_port = sock.getsockname()[1]
        adv_host = "127.0.0.1" if host == "0.0.0.0" else host
        self._bound_addr = f"{adv_host}:{actual_port}"

        config = uvicorn.Config(
            self.app,
            host=host,
            port=actual_port,
            log_level="warning",
            access_log=False,
            lifespan="off",
        )
        started_event = asyncio.Event()

        class _SignalServer(uvicorn.Server):
            async def startup(self, sockets: list[socket.socket] | None = None) -> None:
                await super().startup(sockets=sockets)
                started_event.set()

            def install_signal_handlers(self) -> None:
                # Prevent uvicorn from overwriting process signal handlers during multi-node tests.
                return

        server = _SignalServer(config)

        self._socket = sock
        self._server = server
        self._serve_task = asyncio.create_task(
            server.serve(sockets=[sock]),
            name=f"raftkv-http-{self._self.id}",
        )

        # Wait until uvicorn finishes startup or exits early.
        start_wait = asyncio.create_task(started_event.wait())
        _, pending = await asyncio.wait(
            {start_wait, self._serve_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        for p in pending:
            if p is start_wait:
                p.cancel()
        await asyncio.gather(*(p for p in pending if p is start_wait), return_exceptions=True)

    async def stop(self) -> None:
        self._stopped = True
        server = self._server
        task = self._serve_task
        sock = self._socket
        self._server = None
        self._serve_task = None
        self._socket = None

        if server is not None:
            server.should_exit = True
        if task is not None:
            try:
                await asyncio.wait_for(task, timeout=3.0)
            except TimeoutError:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        if sock is not None:
            sock.close()
        await self._http_client.aclose()

    async def _handle_put_kv(self, request: Request, key: str) -> Response:
        body = await request.body()
        if len(body) > (1 << 20):
            self.metrics.inc_failed()
            return self._error_json(413, "request body too large")

        forwarded = await self._maybe_forward_to_leader(request, body)
        if forwarded is not None:
            return forwarded

        if sm_err := self._check_sm_healthy():
            return sm_err

        try:
            parsed = json.loads(body.decode("utf-8"))
            req = PutRequest.model_validate(parsed)
        except (UnicodeDecodeError, json.JSONDecodeError, ValidationError):
            self.metrics.inc_failed()
            return self._error_json(400, 'invalid JSON body, expected {"value": "..."}')

        payload = json.dumps({"key": key, "value": req.value}, separators=(",", ":")).encode(
            "utf-8"
        )
        t0 = time.perf_counter()
        try:
            idx, term = await self._rf.propose(CommandType.SET, payload, timeout=5.0)
            await self._sm.wait_applied(idx, timeout=5.0)
        except Exception as exc:
            self.metrics.inc_failed()
            return await self._raft_error_response(exc)

        self.metrics.inc_write(time.perf_counter() - t0)
        resp_body = PutResponse(
            key=key,
            value=req.value,
            index=idx,
            term=term,
            leader_id=self._self.id,
        )
        return JSONResponse(
            status_code=200,
            content=resp_body.model_dump(),
            headers={"X-Raft-Leader": self._self.id},
        )

    async def _handle_get_kv(self, request: Request, key: str) -> Response:
        if request.query_params.get("local") != "true":
            forwarded = await self._maybe_forward_to_leader(request, None)
            if forwarded is not None:
                return forwarded

            if sm_err := self._check_sm_healthy():
                return sm_err

            t0 = time.perf_counter()
            try:
                read_idx = await self._rf.read_index(timeout=3.0)
                await self._sm.wait_applied(read_idx, timeout=3.0)
            except Exception as exc:
                self.metrics.inc_failed()
                return await self._raft_error_response(exc)
            read_dur: float | None = time.perf_counter() - t0
        else:
            read_dur = None

        val, found = await self._store.get_kv(key)
        if not found:
            return JSONResponse(
                status_code=404,
                content=ErrorResponse(error="key not found", key=key).model_dump(
                    exclude_none=True
                ),
            )

        self.metrics.inc_read(read_dur)
        return JSONResponse(
            status_code=200,
            content=GetResponse(key=key, value=val).model_dump(),
        )

    async def _handle_delete_kv(self, request: Request, key: str) -> Response:
        forwarded = await self._maybe_forward_to_leader(request, None)
        if forwarded is not None:
            return forwarded

        if sm_err := self._check_sm_healthy():
            return sm_err

        payload = json.dumps({"key": key}, separators=(",", ":")).encode("utf-8")
        t0 = time.perf_counter()
        try:
            idx, term = await self._rf.propose(CommandType.DELETE, payload, timeout=5.0)
            await self._sm.wait_applied(idx, timeout=5.0)
        except Exception as exc:
            self.metrics.inc_failed()
            return await self._raft_error_response(exc)

        self.metrics.inc_delete(time.perf_counter() - t0)
        return JSONResponse(
            status_code=200,
            content=DeleteResponse(
                key=key,
                deleted=True,
                index=idx,
                term=term,
                leader_id=self._self.id,
            ).model_dump(),
            headers={"X-Raft-Leader": self._self.id},
        )

    async def _handle_list_kv(self, request: Request) -> Response:
        limit_raw = request.query_params.get("limit")
        offset_raw = request.query_params.get("offset")
        paginated = offset_raw is not None or limit_raw is not None
        offset = 0
        limit = _MAX_KV_LIST_LIMIT
        if paginated:
            try:
                if offset_raw is not None:
                    offset = int(offset_raw)
                if limit_raw is not None:
                    limit = int(limit_raw)
            except ValueError:
                self.metrics.inc_failed()
                return self._error_json(400, "limit and offset must be integers")
            if offset < 0:
                self.metrics.inc_failed()
                return self._error_json(400, "offset must be non-negative")
            if limit < 0 or limit > _MAX_KV_LIST_LIMIT:
                self.metrics.inc_failed()
                return self._error_json(
                    400, f"limit must be between 0 and {_MAX_KV_LIST_LIMIT}"
                )

        if request.query_params.get("local") != "true":
            forwarded = await self._maybe_forward_to_leader(request, None)
            if forwarded is not None:
                return forwarded

            if sm_err := self._check_sm_healthy():
                return sm_err

            t0 = time.perf_counter()
            try:
                read_idx = await self._rf.read_index(timeout=3.0)
                await self._sm.wait_applied(read_idx, timeout=3.0)
            except Exception as exc:
                self.metrics.inc_failed()
                return await self._raft_error_response(exc)
            read_dur: float | None = time.perf_counter() - t0
        else:
            read_dur = None

        if paginated:
            items = await self._store.list_kv_page(limit=limit, offset=offset)
            keys = list(items.keys())
        else:
            items = await self._store.list_kv()
            keys = sorted(items.keys())
        self.metrics.inc_read(read_dur)
        return JSONResponse(
            status_code=200,
            content=ListResponse(keys=keys, items=items, count=len(keys)).model_dump(),
        )

    async def _maybe_forward_to_leader(
        self, request: Request, body: bytes | None
    ) -> Response | None:
        is_leader, _, leader_id = await self._rf.is_leader()
        if is_leader:
            return None

        if request.headers.get("X-Raft-Forwarded") == "true":
            self.metrics.inc_failed()
            return self._error_json(503, "not leader after request forwarding")

        if not leader_id:
            for n in await self._gather_all_nodes():
                if n.online and n.status == Role.LEADER.label:
                    leader_id = n.id
                    break

        leader_addr = self._peer_http.get(leader_id, "")
        if not leader_id or not leader_addr or leader_id == self._self.id:
            self.metrics.inc_failed()
            return self._error_json(503, "no leader currently elected")

        path_with_query = request.url.path
        if request.url.query:
            path_with_query = f"{path_with_query}?{request.url.query}"

        if request.query_params.get("redirect") == "true":
            target = f"http://{leader_addr}{path_with_query}"
            return JSONResponse(
                status_code=307,
                content={"leader_id": leader_id, "location": target},
                headers={"Location": target, "X-Raft-Leader": leader_id},
            )

        target_url = f"http://{leader_addr}{path_with_query}"
        fwd_headers = {
            "X-Raft-Forwarded": "true",
            "X-Raft-Forwarded-By": self._self.id,
        }
        if ct := request.headers.get("Content-Type"):
            fwd_headers["Content-Type"] = ct

        try:
            resp = await self._http_client.request(
                method=request.method,
                url=target_url,
                content=body,
                headers=fwd_headers,
            )
        except Exception as exc:
            self.metrics.inc_failed()
            return JSONResponse(
                status_code=502,
                content=ErrorResponse(
                    error=f"failed to forward to leader {leader_id}: {exc}",
                    leader_id=leader_id,
                ).model_dump(exclude_none=True),
            )

        self.metrics.inc_forwarded()
        resp_headers = {
            "X-Raft-Leader": leader_id,
            "X-Raft-Forwarded-By": self._self.id,
        }
        return Response(
            content=resp.content,
            status_code=resp.status_code,
            media_type=resp.headers.get("Content-Type", "application/json"),
            headers=resp_headers,
        )

    async def _build_local_node_info(self) -> NodeInfo:
        st = await self._rf.status()
        kc = await self._store.key_count()
        peer_rep = {
            pid: PeerReplicationInfo(
                next_index=r.next_index,
                match_index=r.match_index,
                last_contact=r.last_contact,
                reachable=r.reachable,
            )
            for pid, r in st.peers.items()
        }
        return NodeInfo(
            id=st.id,
            status=st.role,
            online=True,
            term=st.term,
            leader_id=st.leader_id,
            voted_for=st.voted_for,
            commit_index=st.commit_index,
            last_applied=st.last_applied,
            last_log_index=st.last_log_index,
            snapshot_index=st.snapshot_index,
            key_count=kc,
            successful_writes=self.metrics.successful_writes,
            failed_requests=self.metrics.failed_requests,
            http_addr=self._self.http_addr,
            raft_addr=self._self.raft_addr,
            peer_replication=peer_rep,
        )

    async def _fetch_peer_node_info(self, peer: PeerConfig) -> NodeInfo:
        url = f"http://{peer.http_addr}/cluster/node"
        try:
            resp = await self._http_client.get(url, timeout=0.4)
            if resp.status_code != 200:
                return NodeInfo(
                    id=peer.id,
                    status="Offline",
                    online=False,
                    http_addr=peer.http_addr,
                    raft_addr=peer.raft_addr,
                )
            info = NodeInfo.model_validate(resp.json())
            info.online = True
            return info
        except Exception:
            return NodeInfo(
                id=peer.id,
                status="Offline",
                online=False,
                http_addr=peer.http_addr,
                raft_addr=peer.raft_addr,
            )

    async def _gather_all_nodes(self) -> list[NodeInfo]:
        local_task = self._build_local_node_info()
        peer_tasks = [self._fetch_peer_node_info(p) for p in self._peers]
        results: list[NodeInfo] = list(await asyncio.gather(local_task, *peer_tasks))
        results.sort(key=lambda n: n.id)
        return results

    def _check_sm_healthy(self) -> JSONResponse | None:
        if (sm_err := self._sm.failure_reason) is not None:
            self.metrics.inc_failed()
            return self._error_json(503, sm_err)
        return None

    async def _raft_error_response(self, exc: Exception) -> JSONResponse:
        if isinstance(exc, (NotLeaderError, LeadershipLostError)):
            _, _, leader_id = await self._rf.is_leader()
            return JSONResponse(
                status_code=503,
                content=ErrorResponse(
                    error=str(exc),
                    leader_id=leader_id or None,
                ).model_dump(exclude_none=True),
            )
        if isinstance(exc, StateMachineApplyError):
            return self._error_json(503, str(exc))
        if isinstance(exc, (RaftTimeoutError, TimeoutError)):
            return self._error_json(504, str(exc))
        if isinstance(exc, ShutdownError):
            return self._error_json(503, str(exc))
        return self._error_json(503, str(exc))

    @staticmethod
    def _error_json(status_code: int, message: str) -> JSONResponse:
        return JSONResponse(
            status_code=status_code,
            content=ErrorResponse(error=message).model_dump(exclude_none=True),
        )
