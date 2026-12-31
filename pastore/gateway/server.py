"""The Ollama gateway's streaming proxy (R20 to R24, R32): attribute, route, queue, stream through, journal.

Depends on: aiohttp, pastore.gateway.attribution and .queue, pastore.policy, pastore.spec and pastore.state (read-only).
"""

import asyncio
import ipaddress
import json
import posixpath
import re
import socket
import sqlite3
from collections import Counter
from collections.abc import AsyncIterator, Callable, Coroutine, Mapping
from contextlib import suppress
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

import aiohttp
from aiohttp import web
from yarl import URL

from pastore.gateway.attribution import Address, Attribution, is_local
from pastore.gateway.queue import STARVE_AFTER_S, HostQueue
from pastore.policy import Policy, gateway_name_ok
from pastore.spec import WORKSTATION, Level
from pastore.state import StateError, StatePaths, open_state

HOP_BY_HOP = frozenset(
    {
        "connection",
        "keep-alive",
        "proxy-connection",
        "te",
        "trailer",
        "transfer-encoding",
        "upgrade",
    }
)
DROP_REQUEST = HOP_BY_HOP | {"host", "content-length"}
DROP_RESPONSE = HOP_BY_HOP | {"content-length", "date", "server"}
GATED_PATHS = frozenset({"/api/generate", "/api/chat", "/api/embed", "/api/embeddings"})
GATED_PREFIX = "/v1/"
REFUSED_PATHS = frozenset(
    {
        "/api/pull",
        "/api/delete",
        "/api/create",
        "/api/copy",
        "/api/push",
        "/api/signout",
        "/api/experimental/web_fetch",
        "/api/experimental/web_search",
    }
)
REFUSED_PREFIXES = ("/api/blobs/", "/api/user/keys/")
DOCKER_NET = ipaddress.IPv4Network("172.17.0.0/16")
SKIP_AUTO_HEADERS = ("Accept", "Accept-Encoding", "Content-Type", "User-Agent")
CONNECT_TIMEOUT_S = 3.0
UPSTREAM_IDLE_S = 300.0
MAX_BODY_BYTES = 64 * 1024 * 1024
BODY_ROOM_BYTES = 4 * MAX_BODY_BYTES
REQUEST_READ_S = 60.0
CLIENT_STALL_S = 60.0
CLIENT_SNDBUF_BYTES = 64 * 1024
MODEL_PARSE_MAX_BYTES = 1024 * 1024
CLIENT_CLOSED = 499
DROPPED = "the gateway dropped this unfinished request body to make room for another request"
HOST_HINT = "(to allow this name, add it to gateway_names in policy.yaml and restart the gateway)"
STATUS_PATH = "/pastore/status"
UNSAFE = re.compile(r"[^A-Za-z0-9._:/@+-]")
SESSION = web.AppKey("session", aiohttp.ClientSession)
UPSTREAM_IDLE = web.AppKey("upstream_idle_s", float)


@dataclass
class _Journal:
    """What one request knows about itself so far; `_Gateway._gated` writes it as the R32 line when the request ends."""

    level: str = "-"
    source: str = "-"
    model: str = "-"
    host: str = "-"
    granted: float | None = None
    status: str = "500"


def _ip(host: str) -> ipaddress.IPv4Address | ipaddress.IPv6Address | None:
    """`host` as an address, an IPv4-mapped IPv6 one read as its IPv4 address; None when it does not parse."""
    try:
        ip = ipaddress.ip_address(host)
    except ValueError:
        return None
    return ip.ipv4_mapped if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped else ip


def is_loopback(host: str) -> bool:
    """True for 127.0.0.0/8, ::1 and ::ffff:127.x.x.x; an address that does not parse is not loopback."""
    ip = _ip(host)
    return ip is not None and ip.is_loopback


def on_this_machine(peer: str, local: str, proc: Path) -> bool:
    """D-050 (9c): True for a peer in 172.17.0.0/16 or one the attribution calls local (`is_local`, reading `proc`)."""
    ip = _ip(peer)
    return ip is not None and (ip in DOCKER_NET or is_local(ip, _ip(local), proc))


def _host_name(host_header: str) -> str:
    """The host part of a Host header, lower-cased, without the port or a trailing dot; an IPv6 literal loses its brackets."""
    host = host_header.strip().lower()
    if host.startswith("["):
        literal, _, rest = host[1:].partition("]")
        return literal if not rest or rest.startswith(":") else host
    return host.split(":", 1)[0].rstrip(".")


def host_is_known(host_header: str, names: frozenset[str]) -> bool:
    """A Host header a DNS-rebound browser cannot send: empty, `localhost`, an IP literal, or a name the policy lists.

    A hostile page reaches a service on this machine or its network by pointing a name it controls at the address;
    the browser still sends that name in Host. An IP literal and `localhost` are not names a page can point anywhere.
    """
    name = _host_name(host_header)
    return name in ("", "localhost") or _ip(name) is not None or name in names


def _token(value: str) -> str:
    """A space-free journal value: unsafe characters become `_`, at most 100 characters, `-` when empty."""
    return UNSAFE.sub("_", value)[:100] or "-"


def _model_of(body: bytes | bytearray) -> str:
    """The body's `model` as a journal token; `-` when it is absent, not a string, not JSON or too big to parse."""
    if len(body) > MODEL_PARSE_MAX_BYTES:
        return "-"
    try:
        data = json.loads(body)
    except (ValueError, RecursionError):
        return "-"
    model = data.get("model") if isinstance(data, dict) else None
    return _token(model) if isinstance(model, str) else "-"


def _passed(headers: Mapping[str, str], drop: frozenset[str]) -> list[tuple[str, str]]:
    return [(name, value) for name, value in headers.items() if name.lower() not in drop]


def _endpoints(request: web.Request) -> tuple[Address, Address]:
    transport = request.transport
    if transport is None:
        raise ConnectionResetError("the client is already gone")
    peer, local = transport.get_extra_info("peername"), transport.get_extra_info("sockname")
    return (peer[0], peer[1]), (local[0], local[1])


def _failure(exc: Exception) -> str:
    """The journal status of an upstream failure: `upstream-idle` for the idle limit, else `upstream-error`."""
    return "upstream-idle" if isinstance(exc, aiohttp.SocketTimeoutError) else "upstream-error"


class _ClientStalled(Exception):
    """The client's send buffer did not shrink for the stall limit."""


async def _taken(
    sending: Coroutine[Any, Any, None], transport: asyncio.Transport, stall_s: float
) -> None:
    """Await one write to the client; `_ClientStalled` when its send buffer has not shrunk over a whole `stall_s`.

    A write waits only while the buffer is full, and the buffer empties as the client reads, so a reader that keeps
    taking bytes is not cut. The kernel reports that in steps of up to about the socket's send buffer, which is why
    `_pump` keeps that buffer small: a reader must take about one such step per `stall_s` to count as reading. The
    write starts eagerly: one that does not wait costs no trip through the event loop.
    """
    write = asyncio.Task(sending, loop=asyncio.get_running_loop(), eager_start=True)
    try:
        left = transport.get_write_buffer_size()
        while not write.done():
            await asyncio.wait({write}, timeout=stall_s)
            size = transport.get_write_buffer_size()
            if not write.done() and size >= left:
                raise _ClientStalled
            left = size
        write.result()
    finally:
        write.cancel()


async def _pump(
    request: web.Request,
    upstream: aiohttp.ClientResponse,
    response: web.StreamResponse,
    journal: _Journal,
    stall_s: float,
) -> None:
    """Send the headers, then copy the upstream body to the client as it arrives; record how it ended."""
    transport = request.transport
    if transport is None:
        journal.status = "hangup"
        return
    sock = transport.get_extra_info("socket")
    if sock is not None:
        with suppress(OSError):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, CLIENT_SNDBUF_BYTES)
    try:
        await response.prepare(request)
        async for chunk in upstream.content.iter_any():
            await _taken(response.write(chunk), transport, stall_s)
        await _taken(response.write_eof(), transport, stall_s)
    except ConnectionResetError:
        journal.status = "hangup"
    except _ClientStalled:
        journal.status = "client-stall"
        transport.abort()
    except (aiohttp.ClientError, TimeoutError) as exc:
        journal.status = _failure(exc)
        transport.close()
    else:
        journal.status = str(response.status)


@dataclass(eq=False)
class _Upload:
    """One gated request's body for as long as the gateway holds it; `limit` is its read limit while it arrives."""

    source: str
    data: bytearray = field(default_factory=bytearray)
    limit: asyncio.Timeout | None = None
    dropped: bool = False


class _BodyRoom:
    """The memory the bodies of gated requests may hold at once: `limit` bytes in all, half of it for one source.

    A body still arriving gives way when the room is full: the one fed least recently is dropped (503) for the
    request that needs the space, so callers that send part of a body and stall cannot keep the room from others.
    """

    def __init__(self, limit: int, log: Callable[[str], None]) -> None:
        self._limit = limit
        self._log = log
        self._total = 0
        self._held: Counter[str] = Counter()
        self._arriving: dict[_Upload, None] = {}

    def take(self, upload: _Upload, chunk: bytes) -> None:
        """Add `chunk` to the upload; 503 when it was dropped, its source is at its half, or room cannot be made."""
        size = len(chunk)
        if upload.dropped:
            raise self.refusal(DROPPED)
        if self._held[upload.source] + size > self._limit // 2:
            raise self._full(upload.source)
        if self._total + size > self._limit:
            others = [other for other in self._arriving if other is not upload]
            if self._total + size - sum(len(other.data) for other in others) > self._limit:
                raise self._full(upload.source)
            for victim in others:
                if self._total + size <= self._limit:
                    break
                self._log(f"body-dropped source={victim.source} bytes={len(victim.data)}")
                self.end(victim)
                victim.dropped = True
                if victim.limit is not None and not victim.limit.expired():
                    victim.limit.reschedule(asyncio.get_running_loop().time())
        self._arriving.pop(upload, None)
        self._arriving[upload] = None
        upload.data += chunk
        self._total += size
        self._held[upload.source] += size

    def arrived(self, upload: _Upload) -> None:
        """The body is complete: from here it is kept until its request ends."""
        self._arriving.pop(upload, None)

    def end(self, upload: _Upload) -> None:
        """Give back what the upload holds; safe to call again."""
        self._arriving.pop(upload, None)
        self._total -= len(upload.data)
        self._held[upload.source] -= len(upload.data)
        if not self._held[upload.source]:
            del self._held[upload.source]
        upload.data.clear()

    def _full(self, source: str) -> web.HTTPServiceUnavailable:
        self._log(
            f"bodies-full source={source} source_bytes={self._held[source]}"
            f" total_bytes={self._total} limit_bytes={self._limit}"
        )
        return self.refusal(
            f"the gateway already holds {self._total} bytes of request bodies"
            f" ({self._held[source]} from this caller); the limit is {self._limit} in all"
            f" and {self._limit // 2} for one caller"
        )

    @staticmethod
    def refusal(reason: str) -> web.HTTPServiceUnavailable:
        """503 with a JSON error that tells the caller to try again."""
        error = f"{reason}. Retry when earlier requests have ended"
        return web.HTTPServiceUnavailable(
            text=json.dumps({"error": error}), content_type="application/json"
        )


class _Gateway:
    """The per-app state of the gateway: a queue per host, the attribution callable, the journal."""

    def __init__(
        self,
        policy: Policy,
        attribute: Callable[[Address, Address], Attribution],
        state_paths: StatePaths,
        clock: Callable[[], float],
        log: Callable[[str], None],
        starve_after_s: float,
        started_at: str,
        proc: Path,
        request_read_s: float,
        client_stall_s: float,
        body_room_bytes: int,
    ) -> None:
        self._policy = policy
        self._names = frozenset(policy.gateway_names)
        self._started_at = started_at
        self._proc = proc
        self._attribute = attribute
        self._state_paths = state_paths
        self._clock = clock
        self._log = log
        self._read_timeout_s = request_read_s
        self._stall_s = client_stall_s
        self._room = _BodyRoom(body_room_bytes, log)
        self._queues = {
            name: HostQueue(
                name,
                host.parallel * host.max_models,
                clock,
                self._starved,
                starve_after_s=starve_after_s,
            )
            for name, host in policy.hosts.items()
        }

    def _starved(self, host: str, level: Level, label: str, waited_s: float) -> None:
        name = level.name.lower()
        self._log(
            f"starved host={host} level={name} source={label} waited_ms={int(waited_s * 1000)}"
        )

    async def handle(self, request: web.Request) -> web.StreamResponse:
        """Serve one request: the status page, a gated inference request, a refusal or an ungated pass-through."""
        if not request.raw_path.startswith("/"):
            raise web.HTTPBadRequest()
        path = request.path
        if (refusal := self._refuse_unknown_host(request, path)) is not None:
            return refusal
        if path == "/pastore" or path.startswith("/pastore/"):
            return self._pastore(request)
        if (refusal := await self._refuse_off_machine(request, path)) is not None:
            return refusal
        if request.method == "POST" and (path in GATED_PATHS or path.startswith(GATED_PREFIX)):
            return await self._gated(request)
        data = request.content if request.can_read_body else None
        return await self._relay(request, self._policy.hosts[WORKSTATION].url, data, _Journal())

    def _pastore(self, request: web.Request) -> web.Response:
        if request.method != "GET" or request.path != STATUS_PATH:
            raise web.HTTPNotFound()
        peername = request.transport.get_extra_info("peername") if request.transport else None
        if not peername or not is_loopback(peername[0]):
            raise web.HTTPForbidden()
        hosts = {name: asdict(queue.snapshot()) for name, queue in self._queues.items()}
        return web.json_response({"hosts": hosts, "started_at": self._started_at})

    def _refuse_unknown_host(self, request: web.Request, path: str) -> web.Response | None:
        """403 for any request whose Host header is a name this gateway does not go by (`host_is_known`); else None."""
        header = request.headers.get("Host", "")
        if host_is_known(header, self._names):
            return None
        try:
            peer = _endpoints(request)[0][0]
        except ConnectionResetError:
            peer = ""
        name = _token(_host_name(header))
        listable = name == _host_name(header) and gateway_name_ok(name)
        self._log(
            f"refused host={name} peer={_token(peer)} route={_token(path)}"
            + (f" {HOST_HINT}" if listable else "")
        )
        error = f"this gateway does not go by the host name {name}: call it by IP address or as localhost"
        if listable:
            error += f", or add {name} to gateway_names in policy.yaml and restart pastore-gateway"
        return web.json_response({"error": error}, status=403)

    async def _refuse_off_machine(self, request: web.Request, path: str) -> web.Response | None:
        """403 for a model-changing, account or web-fetching route from a peer that is not on this machine (D-050 (9c), D-052 (4)); None for anything else.

        A path is refused when it matches with its slashes collapsed or with its dot segments also resolved: the
        gateway relays the path as sent and Ollama's router does not resolve an escaped `%2e%2e`, so
        `/api/user/keys/%2e%2e` is the key route with the parameter `..` (it signs the machine out), though
        resolved it reads `/api/user`.
        """
        collapsed = re.sub("/+", "/", path)
        routes = (collapsed, posixpath.normpath(collapsed))
        if not any(r in REFUSED_PATHS or f"{r}/".startswith(REFUSED_PREFIXES) for r in routes):
            return None
        try:
            (peer, _), (local, _) = _endpoints(request)
        except ConnectionResetError:
            peer = local = ""
        on_machine = await asyncio.get_running_loop().run_in_executor(
            None, on_this_machine, peer, local, self._proc
        )
        if on_machine:
            return None
        self._log(f"refused route={_token(path)} peer={_token(peer)}")
        error = "this route is refused from off this machine"
        return web.json_response({"error": error}, status=403)

    async def _gated(self, request: web.Request) -> web.StreamResponse:
        started = self._clock()
        journal = _Journal()
        try:
            peer, local = _endpoints(request)
            declared = request.content_length
            if declared is not None and declared > MAX_BODY_BYTES:
                raise web.HTTPRequestEntityTooLarge(MAX_BODY_BYTES, declared)
            loop = asyncio.get_running_loop()
            who = await loop.run_in_executor(None, self._attribute, peer, local)
            journal.level, journal.source = who.level.name.lower(), _token(who.source)
            journal.host = await loop.run_in_executor(None, self._host_for, who)
            queue = self._queues[journal.host]
            upload = _Upload(journal.source)
            try:
                await self._read_body(request, upload)
                journal.model = await loop.run_in_executor(None, _model_of, upload.data)
                grant = await queue.acquire(who.level, journal.source)
                journal.granted = self._clock()
                try:
                    return await self._relay(
                        request, self._policy.hosts[journal.host].url, upload.data, journal
                    )
                finally:
                    queue.release(grant)
            finally:
                self._room.end(upload)
        except asyncio.CancelledError:
            journal.status = "hangup"
            raise
        except ConnectionResetError:
            journal.status = "hangup"
            return web.Response(status=CLIENT_CLOSED)
        except web.HTTPException as exc:
            journal.status = str(exc.status)
            raise
        finally:
            self._write_journal(journal, started)

    async def _read_body(self, request: web.Request, upload: _Upload) -> None:
        """Read the whole request body into the upload before the request may queue, so no slot waits on an upload.

        Each piece is counted against the body room as it arrives, so waiting bodies are bounded and a caller that
        announces a body without sending it holds neither room nor slot; it gets 408 at the read limit, 413 past
        the size cap, 503 when the room is full or the room dropped it.
        """
        try:
            async with asyncio.timeout(self._read_timeout_s) as upload.limit:
                async for chunk in request.content.iter_any():
                    if len(upload.data) + len(chunk) > MAX_BODY_BYTES:
                        raise web.HTTPRequestEntityTooLarge(
                            MAX_BODY_BYTES, len(upload.data) + len(chunk)
                        )
                    self._room.take(upload, chunk)
        except TimeoutError as exc:
            if not upload.dropped:
                raise web.HTTPRequestTimeout(text="the request body stalled") from exc
        if upload.dropped:
            raise _BodyRoom.refusal(DROPPED)
        self._room.arrived(upload)

    def _write_journal(self, journal: _Journal, started: float) -> None:
        now = self._clock()
        granted = now if journal.granted is None else journal.granted
        self._log(
            f"request level={journal.level} source={journal.source} model={journal.model}"
            f" host={journal.host} wait_ms={int((granted - started) * 1000)}"
            f" run_ms={int((now - granted) * 1000)} status={journal.status}"
        )

    def _host_for(self, who: Attribution) -> str:
        """R24: levels 1-5 go to the workstation; batch goes to its run's host, else the workstation. R36: a CPU job's run, started with no model, is refused (403)."""
        if who.level is not Level.BATCH or who.run_id is None:
            return WORKSTATION
        try:
            state = open_state(self._state_paths, readonly=True)
            try:
                run = state.get_run(who.run_id)
            finally:
                state.close()
        except (StateError, sqlite3.Error, OSError):
            return WORKSTATION
        if run is not None and not run.model:
            raise web.HTTPForbidden(text="a CPU job is given no model: its task declares needs")
        return run.host if run is not None and run.host in self._policy.hosts else WORKSTATION

    async def _relay(
        self,
        request: web.Request,
        base_url: str,
        data: bytes | bytearray | aiohttp.StreamReader | None,
        journal: _Journal,
    ) -> web.StreamResponse:
        """Forward the request to the host and stream its answer back; 502 if it cannot be reached."""
        url = URL(base_url + request.raw_path, encoded=True)
        try:
            upstream = await request.app[SESSION].request(
                request.method,
                url,
                headers=_passed(request.headers, DROP_REQUEST),
                data=data,
                allow_redirects=False,
            )
        except (aiohttp.ClientError, TimeoutError) as exc:
            journal.status = _failure(exc)
            if journal.status == "upstream-idle":
                idle = f"upstream idle: no bytes from Ollama for {request.app[UPSTREAM_IDLE]:g} s"
                return web.json_response({"error": idle}, status=504)
            return web.json_response({"error": f"upstream unreachable: {exc}"}, status=502)
        async with upstream:
            response = web.StreamResponse(
                status=upstream.status,
                reason=upstream.reason,
                headers=_passed(upstream.headers, DROP_RESPONSE),
            )
            await _pump(request, upstream, response, journal, self._stall_s)
        return response


async def _upstream_session(app: web.Application) -> AsyncIterator[None]:
    """One upstream client for the app's life: no pool limit, 3 s to connect, no total timeout, the idle limit per read."""
    session = aiohttp.ClientSession(
        connector=aiohttp.TCPConnector(limit=0),
        timeout=aiohttp.ClientTimeout(
            total=None, connect=CONNECT_TIMEOUT_S, sock_read=app[UPSTREAM_IDLE]
        ),
        auto_decompress=False,
        skip_auto_headers=SKIP_AUTO_HEADERS,
    )
    app[SESSION] = session
    yield
    await session.close()


def make_app(
    policy: Policy,
    attribute: Callable[[Address, Address], Attribution],
    *,
    state_paths: StatePaths,
    clock: Callable[[], float],
    log: Callable[[str], None],
    started_at: str,
    starve_after_s: float = STARVE_AFTER_S,
    upstream_idle_s: float = UPSTREAM_IDLE_S,
    request_read_s: float = REQUEST_READ_S,
    client_stall_s: float = CLIENT_STALL_S,
    body_room_bytes: int = BODY_ROOM_BYTES,
    proc: Path = Path("/proc"),
) -> web.Application:
    """Build the gateway application; the caller runs it with `handler_cancellation=True`.

    `started_at` is the gateway's start as UTC ISO-8601; `/pastore/status` reports it, so the dispatcher can tell a
    run that a gateway restart cut short (D-050 (4)). A relayed reply that gets no bytes from the upstream for
    `upstream_idle_s` is ended, and so is one whose client stops taking it for `client_stall_s`. A gated request's
    body must arrive within `request_read_s`, and all such bodies together hold at most `body_room_bytes`. `proc`
    is where the refused routes' peer check reads the host's own addresses.
    """
    gateway = _Gateway(
        policy,
        attribute,
        state_paths,
        clock,
        log,
        starve_after_s,
        started_at,
        proc,
        request_read_s,
        client_stall_s,
        body_room_bytes,
    )
    app = web.Application(handler_args={"auto_decompress": False})
    app[UPSTREAM_IDLE] = upstream_idle_s
    app.cleanup_ctx.append(_upstream_session)
    app.router.add_route("*", "/{tail:.*}", gateway.handle)
    return app
