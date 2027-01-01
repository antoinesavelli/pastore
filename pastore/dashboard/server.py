"""The dashboard's web server: the page, its script, styles and typefaces, the snapshot (collected at most once per 5 s) and a health answer; GET only.

Depends on: aiohttp, pastore.dashboard.page and .shapes, pastore.gateway.server (the Host check), the `fonts/` folder beside this file.
"""

import asyncio
import json
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from aiohttp import hdrs, web
from aiohttp.typedefs import Handler, Middleware

from pastore.dashboard.page import PAGE, SCRIPT, STYLE
from pastore.dashboard.shapes import Build, Collect
from pastore.gateway.server import host_is_known

COLLECT_EVERY = timedelta(seconds=5)
COLLECT_TIMEOUT_S = 20.0
# Read once at import; a typeface is served by its exact file name, never by a path a request names.
FONTS = {
    font.name: font.read_bytes()
    for font in sorted(Path(__file__).with_name("fonts").glob("*.woff"))
}
HEADERS = {
    "Content-Security-Policy": "default-src 'self'",
    "X-Frame-Options": "DENY",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
}


@dataclass(frozen=True)
class _Answer:
    """One `/snapshot.json` answer: its status and its JSON body."""

    status: int
    body: str


class _Snapshots:
    """The one collection every `/snapshot.json` request shares: at most one runs, and at most one starts per window."""

    def __init__(
        self,
        collect: Collect,
        build: Build,
        clock: Callable[[], datetime],
        log: Callable[[str], None],
    ) -> None:
        self._collect = collect
        self._build = build
        self._clock = clock
        self._log = log
        self._task: asyncio.Task[_Answer] | None = None
        self._started: datetime | None = None
        self._deadline = 0.0
        self._failure = ""

    async def answer(self) -> _Answer:
        """The window's answer, waiting for the running collection until 20 s after it started, then 503."""
        now, loop = self._clock(), asyncio.get_running_loop()
        task = self._task
        if task is None or (task.done() and not self._fresh(now)):
            self._started, self._deadline = now, loop.time() + COLLECT_TIMEOUT_S
            task = self._task = asyncio.create_task(self._collected(now))
        left = self._deadline - loop.time()
        if left > 0:
            await asyncio.wait({task}, timeout=left)
        if task.done():
            return task.result()
        return self._failed(f"collecting is taking longer than {COLLECT_TIMEOUT_S:g} s")

    def _fresh(self, now: datetime) -> bool:
        """True inside the window; a clock set back ends it, or the page would freeze until the clock caught up."""
        return self._started is not None and timedelta(0) <= now - self._started < COLLECT_EVERY

    async def _collected(self, now: datetime) -> _Answer:
        try:
            body = await asyncio.to_thread(self._snapshot, now)
        except Exception as exc:
            return self._failed(f"collecting failed: {type(exc).__name__}", str(exc))
        self._failure = ""
        return _Answer(200, body)

    def _snapshot(self, now: datetime) -> str:
        """Collect, build and serialize, in a worker thread; a NaN raises, because browsers cannot parse it."""
        return json.dumps(self._build(self._collect(now), now), allow_nan=False)

    def _failed(self, reason: str, detail: str = "") -> _Answer:
        """A 503 with the reason; the journal gets the detail too, once per change of failure, not once per poll."""
        line = " ".join(f"{reason} {detail}".split())
        if line != self._failure:
            self._failure = line
            self._log(line)
        return _Answer(503, json.dumps({"error": reason}))


def _guard(names: frozenset[str]) -> Middleware:
    """Refuse a foreign or missing Host name (403), then any method but GET (405), on every path."""

    @web.middleware
    async def guard(request: web.Request, handler: Handler) -> web.StreamResponse:
        host = request.headers.get(hdrs.HOST, "")
        named = host.split(":", 1)[0].strip(" .") != ""
        if not named or not host_is_known(host, names):
            raise web.HTTPForbidden(text="this dashboard does not go by that host name")
        if request.method != hdrs.METH_GET:
            raise web.HTTPMethodNotAllowed(request.method, [hdrs.METH_GET])
        return await handler(request)

    return guard


async def _add_headers(request: web.Request, response: web.StreamResponse) -> None:
    response.headers.update(HEADERS)


def _static(text: str, content_type: str) -> Handler:
    async def handle(request: web.Request) -> web.Response:
        return web.Response(text=text, content_type=content_type)

    return handle


def _typeface(body: bytes) -> Handler:
    async def handle(request: web.Request) -> web.Response:
        return web.Response(body=body, content_type="font/woff")

    return handle


def make_app(
    collect: Collect,
    build: Build,
    clock: Callable[[], datetime],
    names: tuple[str, ...],
    log: Callable[[str], None],
) -> web.Application:
    """Build the read-only dashboard application; `names` are the host names it answers to besides an IP and localhost."""
    snapshots = _Snapshots(collect, build, clock, log)

    async def page(request: web.Request) -> web.Response:
        log("GET /")
        return web.Response(text=PAGE, content_type="text/html")

    async def snapshot(request: web.Request) -> web.Response:
        answer = await snapshots.answer()
        return web.json_response(text=answer.body, status=answer.status)

    app = web.Application(middlewares=[_guard(frozenset(name.lower() for name in names))])
    app.on_response_prepare.append(_add_headers)
    app.router.add_get("/", page)
    app.router.add_get("/dashboard.js", _static(SCRIPT, "text/javascript"))
    app.router.add_get("/dashboard.css", _static(STYLE, "text/css"))
    for name, body in FONTS.items():
        app.router.add_get(f"/fonts/{name}", _typeface(body))
    app.router.add_get("/snapshot.json", snapshot)
    app.router.add_get("/healthz", _static("ok\n", "text/plain"))
    return app
