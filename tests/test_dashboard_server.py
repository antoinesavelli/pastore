"""Pins the dashboard's server, page and entry point: GET only, the headers, the Host check, one shared collection, a page that holds no snapshot text, the warnings in the snapshot and the log.

Depends on: pastore.dashboard.server, page and __main__, tests.dashboard_fixtures, tests.gateway_fakes.serve, aiohttp and pytest; binds 127.0.0.1 port 0 only.
"""

import asyncio
import json
import re
import sys
import threading
from collections.abc import AsyncIterator, Callable, Coroutine
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from html.parser import HTMLParser
from pathlib import Path
from types import SimpleNamespace
from typing import Any, NamedTuple

import aiohttp
import pytest
from aiohttp import web

from pastore.dashboard import __main__ as entry
from pastore.dashboard import page, rules, server
from pastore.dashboard.shapes import (
    SAMPLE_DATA,
    HostModels,
    Inputs,
    Limits,
    Reading,
    Settings,
    StateView,
)
from pastore.dashboard.snapshot import build_snapshot
from pastore.policy import PolicyError
from tests import dashboard_fixtures as fixtures
from tests.gateway_fakes import serve
from tests.test_invariants import clock_violations

FONTS = (
    "DMSerifDisplay-Italic.woff",
    "DMSerifDisplay-Regular.woff",
    "LibreFranklin-Regular.woff",
    "LibreFranklin-SemiBold.woff",
)
FONT_FOLDER = Path(server.__file__).with_name("fonts")
ROUTES = {
    "/": "text/html",
    "/dashboard.js": "text/javascript",
    "/dashboard.css": "text/css",
    "/snapshot.json": "application/json",
    "/healthz": "text/plain",
    **{f"/fonts/{name}": "font/woff" for name in FONTS},
}
UNKNOWN = "/nothing-here"
HEADERS = {
    "Content-Security-Policy": "default-src 'self'",
    "X-Frame-Options": "DENY",
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
}
METHODS = ("POST", "PUT", "PATCH", "DELETE", "HEAD", "OPTIONS")
NOW = datetime(2026, 1, 15, 12, 0, tzinfo=UTC)
EXECUTOR = "executor"  # the second machine in this file's pretend policy
HOSTILE = ("<script>alert(1)</script>", '"><img src=x onerror=y>')


class Reply(NamedTuple):
    status: int
    content_type: str
    text: str
    headers: Any
    body: bytes = b""


class Clock:
    """A datetime clock the test moves by hand."""

    def __init__(self) -> None:
        self.now = NOW

    def __call__(self) -> datetime:
        return self.now

    def move(self, seconds: float) -> None:
        self.now += timedelta(seconds=seconds)


class Collector:
    """Counts its calls and returns the given inputs; it can raise, or block until released, and records any overlap."""

    def __init__(self, given: Inputs | None = None) -> None:
        self.given = fixtures.load()[0] if given is None else given
        self.calls: list[datetime] = []
        self.error: Exception | None = None
        self.release = threading.Event()
        self.release.set()
        self.threads: set[int] = set()
        self._lock = threading.Lock()
        self.overlapped = False

    def __call__(self, now: datetime) -> Inputs:
        self.overlapped |= not self._lock.acquire(blocking=False)
        try:
            self.calls.append(now)
            self.threads.add(threading.get_ident())
            assert self.release.wait(20), "the test never released the collector"
            if self.error is not None:
                raise self.error
            return self.given
        finally:
            if self._lock.locked():
                self._lock.release()


class Rig:
    """The app on a free port, with its collector, clock and log."""

    def __init__(self, collector: Collector, clock: Clock, log: list[str]) -> None:
        self.collector, self.clock, self.log = collector, clock, log
        self.url = ""
        self.session: aiohttp.ClientSession

    async def send(self, method: str, path: str, host: str | None = None) -> Reply:
        headers = {} if host is None else {"Host": host}
        async with self.session.request(method, self.url + path, headers=headers) as answer:
            body = await answer.read()
            text = body.decode(errors="replace")
            return Reply(answer.status, answer.content_type, text, answer.headers, body)

    async def get(self, path: str, host: str | None = None) -> Reply:
        return await self.send("GET", path, host)


@asynccontextmanager
async def rig(
    collector: Collector | None = None, names: tuple[str, ...] = ()
) -> AsyncIterator[Rig]:
    r = Rig(collector or Collector(), Clock(), [])
    app = server.make_app(r.collector, build_snapshot, r.clock, names, r.log.append)
    runner, r.url = await serve(app)
    async with aiohttp.ClientSession() as r.session:
        try:
            yield r
        finally:
            r.collector.release.set()
            await runner.cleanup()


def run(scenario: Callable[[], Coroutine[Any, Any, None]]) -> None:
    asyncio.run(asyncio.wait_for(scenario(), 30))


def assert_headers(reply: Reply) -> None:
    assert {name: reply.headers.getall(name) for name in HEADERS} == {
        name: [value] for name, value in HEADERS.items()
    }


async def until(condition: Callable[[], bool]) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.005)


def test_every_route_answers_get_with_its_type_and_the_four_headers() -> None:
    async def scenario() -> None:
        async with rig() as r:
            bodies = {}
            for path, content_type in ROUTES.items():
                reply = await r.get(path)
                assert (reply.status, reply.content_type) == (200, content_type), path
                assert_headers(reply)
                bodies[path] = reply.text
            assert bodies["/"] == page.PAGE
            assert bodies["/dashboard.js"] == page.SCRIPT
            assert bodies["/dashboard.css"] == page.STYLE
            for name in FONTS:
                font = (await r.get(f"/fonts/{name}")).body
                assert font[:4] == b"wOFF" and font == (FONT_FOLDER / name).read_bytes(), name
            given, _, _ = fixtures.load()
            assert json.loads(bodies["/snapshot.json"]) == build_snapshot(given, NOW)
            missing = await r.get(UNKNOWN)
            assert missing.status == 404
            assert_headers(missing)

    run(scenario)


def test_a_typeface_is_served_by_its_exact_name_and_nothing_else_under_that_path() -> None:
    """The folder's other files, a folder listing and a path that climbs out of it are all 404."""
    assert sorted(font.name for font in FONT_FOLDER.glob("*.woff")) == sorted(FONTS)
    assert {"NOTICE.txt", "OFL.txt"} <= {other.name for other in FONT_FOLDER.iterdir()}

    async def scenario() -> None:
        async with rig() as r:
            for path in (
                "/fonts/",
                "/fonts/NOTICE.txt",
                "/fonts/OFL.txt",
                "/fonts/..%2Fserver.py",
                "/fonts/%2e%2e/server.py",
                "/fonts/LibreFranklin-Regular.woff/",
                "/fonts/librefranklin-regular.woff",
            ):
                reply = await r.get(path)
                assert reply.status == 404, path
                assert_headers(reply)

    run(scenario)


def test_every_other_method_is_refused_on_every_path() -> None:
    """405 for each, an unknown path and HEAD included, with `Allow: GET`; none of them collects or logs."""

    async def scenario() -> None:
        async with rig() as r:
            for path in (*ROUTES, UNKNOWN):
                for method in METHODS:
                    reply = await r.send(method, path)
                    assert (reply.status, reply.headers["Allow"]) == (405, "GET"), (method, path)
                    assert_headers(reply)
            assert r.collector.calls == [] and r.log == []

    run(scenario)


def test_a_foreign_host_name_is_refused_on_every_route() -> None:
    """403 before anything runs; an IP address, localhost and a configured name (any case) pass on every route."""

    async def scenario() -> None:
        async with rig(names=("Dash-Box",)) as r:
            for path in (*ROUTES, UNKNOWN):
                for host in ("evil.example", "dash-box.evil.example:80", "127.0.0.1.evil.example"):
                    reply = await r.get(path, host)
                    assert reply.status == 403, (host, path)
                    assert_headers(reply)
            assert (await r.send("POST", "/", "evil.example")).status == 403
            assert r.collector.calls == [] and r.log == []
            for path in ROUTES:
                for host in ("10.0.0.5:11437", "[::1]:11437", "localhost", "dash-box:11437"):
                    assert (await r.get(path, host)).status == 200, (host, path)

    run(scenario)


@pytest.mark.parametrize(
    "head", ["1.0", "1.1\r\nHost:", "1.1\r\nHost: :80", "1.1\r\nHost: .", "1.1\r\nHost: ::1"]
)
def test_a_request_that_names_no_host_is_refused(head: str) -> None:
    """An HTTP/1.1 request without any Host line never gets this far: aiohttp's parser answers it 400."""

    async def scenario() -> None:
        async with rig() as r:
            address, port = r.url.removeprefix("http://").split(":")
            reader, writer = await asyncio.open_connection(address, int(port))
            writer.write(f"GET /healthz HTTP/{head}\r\nConnection: close\r\n\r\n".encode())
            assert (await reader.read()).split(b" ", 2)[1] == b"403"
            writer.close()

    run(scenario)


def test_collection_happens_at_most_once_per_five_seconds() -> None:
    """The window runs on the injected clock from the start of a collection; a clock set back does not freeze the page."""

    async def scenario() -> None:
        async with rig() as r:
            first = await r.get("/snapshot.json")
            r.clock.move(4.9)
            assert (await r.get("/snapshot.json")).text == first.text
            assert r.collector.calls == [NOW]
            r.clock.move(0.1)
            second = await r.get("/snapshot.json")
            assert json.loads(second.text)["at"] == (NOW + timedelta(seconds=5)).isoformat()
            assert len(r.collector.calls) == 2
            r.clock.move(-3600)
            await r.get("/snapshot.json")
            assert len(r.collector.calls) == 3

    run(scenario)


def test_concurrent_requests_share_one_collection_off_the_event_loop() -> None:
    """Ten requests that arrive while a collection runs, some after its window has passed, all get its one result."""

    async def scenario() -> None:
        async with rig() as r:
            r.collector.release.clear()
            early = [asyncio.create_task(r.get("/snapshot.json")) for _ in range(5)]
            await until(lambda: bool(r.collector.calls))
            r.clock.move(6)
            late = [asyncio.create_task(r.get("/snapshot.json")) for _ in range(5)]
            assert (await r.get("/healthz")).status == 200
            await asyncio.sleep(0.1)
            assert not any(task.done() for task in early + late)
            r.collector.release.set()
            replies = await asyncio.gather(*early, *late)
            assert {(reply.status, reply.text) for reply in replies} == {(200, replies[0].text)}
            assert r.collector.calls == [NOW] and not r.collector.overlapped
            assert threading.get_ident() not in r.collector.threads

    run(scenario)


def test_a_raising_collector_gives_503_and_the_page_still_answers() -> None:
    """The reason names the error's type only; its text goes to the log once, and a failure is not retried inside the window."""

    async def scenario() -> None:
        async with rig() as r:
            r.collector.error = OSError("cannot read\n/private/path")
            for _ in range(2):
                reply = await r.get("/snapshot.json")
                assert (reply.status, reply.content_type) == (503, "application/json")
                assert json.loads(reply.text) == {"error": "collecting failed: OSError"}
                assert_headers(reply)
            assert len(r.collector.calls) == 1
            r.clock.move(5)
            assert (await r.get("/snapshot.json")).status == 503
            assert len(r.collector.calls) == 2
            assert r.log == ["collecting failed: OSError cannot read /private/path"]
            assert (await r.get("/")).status == (await r.get("/healthz")).status == 200
            r.collector.error = None
            r.clock.move(5)
            assert (await r.get("/snapshot.json")).status == 200

    run(scenario)


def test_a_snapshot_that_is_not_json_gives_503() -> None:
    """A NaN would reach the browser as text it cannot parse, so it is a failure here."""

    async def scenario() -> None:
        log: list[str] = []
        app = server.make_app(
            Collector(), lambda given, now: {"x": float("nan")}, Clock(), (), log.append
        )
        runner, url = await serve(app)
        try:
            async with (
                aiohttp.ClientSession() as session,
                session.get(url + "/snapshot.json") as reply,
            ):
                assert reply.status == 503
        finally:
            await runner.cleanup()

    run(scenario)


def test_a_hanging_collector_gives_503_and_is_never_doubled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Past the limit every request is answered 503 while the one hung collection stays the only one; it recovers once that ends."""
    assert server.COLLECT_TIMEOUT_S == 20
    monkeypatch.setattr(server, "COLLECT_TIMEOUT_S", 0.2)

    async def scenario() -> None:
        async with rig() as r:
            r.collector.release.clear()
            for _ in range(3):
                reply = await r.get("/snapshot.json")
                assert reply.status == 503
                assert "longer than 0.2 s" in json.loads(reply.text)["error"]
                assert (await r.get("/")).status == (await r.get("/healthz")).status == 200
                r.clock.move(60)
            assert r.collector.calls == [NOW]
            assert [line for line in r.log if line != "GET /"] == [
                "collecting is taking longer than 0.2 s"
            ]
            monkeypatch.setattr(server, "COLLECT_TIMEOUT_S", 20)
            r.collector.release.set()
            async with asyncio.timeout(5):
                while (reply := await r.get("/snapshot.json")).status != 200:
                    await asyncio.sleep(0.01)
            assert json.loads(reply.text)["at"] == r.clock.now.isoformat()
            assert len(r.collector.calls) == 2 and not r.collector.overlapped

    run(scenario)


def test_the_page_logs_one_line_per_open_and_polls_log_nothing() -> None:
    async def scenario() -> None:
        async with rig() as r:
            for path in (*ROUTES, "/snapshot.json", UNKNOWN):
                await r.get(path)
            assert r.log == ["GET /"]
            await r.get("/?again=1")
            assert r.log == ["GET /", "GET /"]

    run(scenario)


class Markup(HTMLParser):
    """Collects what the security header would block and every address the page references."""

    def __init__(self) -> None:
        super().__init__()
        self.found: list[str] = []
        self.references: list[str] = []
        self._in_script = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        self._in_script = tag == "script"
        if tag in {"style", "base", "iframe", "object", "embed"}:
            self.found.append(f"<{tag}>")
        for name, value in attrs:
            if name == "style" or name.startswith("on"):
                self.found.append(f"{tag} {name}=")
            if name in {"src", "href", "action"}:
                self.references.append(value or "")

    def handle_endtag(self, tag: str) -> None:
        self._in_script = False

    def handle_data(self, data: str) -> None:
        if self._in_script and data.strip():
            self.found.append("inline script")


def scan(html: str) -> Markup:
    markup = Markup()
    markup.feed(html)
    markup.close()
    return markup


SINKS = re.compile(
    r"innerHTML|outerHTML|insertAdjacentHTML|document\.write|\beval\b|\bFunction\b|srcdoc"
    r"|DOMParser|createContextualFragment|setAttribute|cssText|javascript:|https?://"
)


def test_the_page_holds_nothing_inline_and_loads_only_its_own_routes() -> None:
    """The scanners are first shown to catch each thing they look for."""
    bad = scan("<style>a{}</style><script>x()</script><p style='a' onclick='b'><img src=/z>")
    assert bad.found == ["<style>", "inline script", "p style=", "p onclick="]
    assert bad.references == ["/z"]
    assert SINKS.search("node.innerHTML = name") and SINKS.search("eval(name)")

    markup = scan(page.PAGE)
    assert markup.found == []
    assert sorted(markup.references) == ["/dashboard.css", "/dashboard.js"]
    assert set(markup.references) <= set(ROUTES)
    assert SINKS.findall(page.SCRIPT) == []
    fonts = sorted(f"/fonts/{name}" for name in FONTS)
    assert sorted(re.findall(r"url\(([^)]*)\)", page.STYLE)) == fonts
    assert re.findall(r"@import|//|expression\(", page.STYLE) == []
    assert re.findall(r'fetch\("([^"]*)"', page.SCRIPT) == ["/snapshot.json"]
    assert SAMPLE_DATA in page.PAGE


def test_the_script_only_touches_elements_the_page_has() -> None:
    ids = set(re.findall(r'getElementById\("([^"]*)"\)', page.SCRIPT))
    assert ids and ids <= set(re.findall(r'id="([^"]*)"', page.PAGE))


def test_everything_that_sticks_to_the_top_is_in_one_box_so_nothing_overlaps() -> None:
    """Two elements stuck at the same height cover each other when the page is scrolled."""
    assert re.findall(r"^(.*?) \{[^}]*position: (?:sticky|fixed)", page.STYLE, re.MULTILINE) == [
        "#notices"
    ]
    box = page.PAGE.partition('<div id="notices"')[2].partition("</div>")[0]
    assert re.findall(r'id="([^"]*)"', box) == ["problem", "warnings"]
    assert "className" not in page.SCRIPT.partition("function showScheduler")[2]


def test_only_the_warnings_and_the_refresh_problem_are_read_out_when_they_change() -> None:
    """A line rewritten at every refresh, like the scheduler's, must not be a live region: a screen reader would repeat it."""
    assert re.findall(r'id="([^"]*)"[^>]*role="status"', page.PAGE) == ["problem", "warnings"]
    assert "if (said !== lastWarnings)" in page.SCRIPT
    assert "if (line.textContent !== words) line.textContent = words;" in page.SCRIPT


def test_the_first_screen_is_the_glance_and_the_rest_is_folded_away() -> None:
    """D-081: the bars, the job counts and the warnings are outside the closed Details; "All clear" waits for good data and no notice."""
    first, _, folded = page.PAGE.partition("<details>\n")
    assert all(f'id="{name}"' in first for name in ("notices", "clear", "summary"))
    assert all(f'id="{name}"' in folded for name in ("scheduler", "key", "bands", "footer"))
    assert '<p id="clear" hidden>' in first
    assert 'getElementById("clear").hidden = !lastGood || !box.hidden;' in page.SCRIPT


def test_a_hidden_machine_loses_its_bars_only() -> None:
    """D-081: hiding a machine must never hide one of its jobs or a warning about it."""
    assert 'id="machines"' in page.PAGE.partition("<details>\n")[0]
    hide = page.SCRIPT.partition("function hidePanels() {")[2].partition("\n}")[0]
    assert re.findall(r'querySelectorAll\("([^"]*)"\)', hide) == [".panel"]
    assert page.SCRIPT.count("hidden.has(") == 2


def test_the_warnings_box_is_off_the_page_while_it_is_empty() -> None:
    """An empty box that takes the keyboard's focus is a stop with nothing in it; both of its writers tidy it."""
    assert '<div id="notices" role="region"' in page.PAGE
    assert re.findall(r'<div id="notices"[^>]*>', page.PAGE)[0].endswith(' tabindex="0" hidden>')
    for writer in ("function draw(", "function showProblem("):
        assert "tidyNotices();" in page.SCRIPT.partition(writer)[2].partition("\n}\n")[0], writer


def test_the_page_has_words_for_every_kind_of_warning() -> None:
    kinds = {
        rules.SCHEDULER_DOWN,
        rules.UNREACHABLE,
        rules.SOURCE_STALE,
        rules.SOURCE_UNREAD,
        rules.GROUP_STALE,
        rules.GROUP_UNREAD,
        rules.JOB_OVER_ASK,
        rules.MODEL_OVER_ASK,
        rules.JOB_WAITING,
    }
    worded = page.SCRIPT.partition("const WARNINGS = new Map([")[2].partition("]);")[0]
    assert set(re.findall(r'^  \["([^"]*)", ', worded, re.MULTILINE)) == kinds


def test_a_hostile_name_stays_a_json_string_and_never_reaches_html() -> None:
    """The names come back unchanged from `/snapshot.json`; every other route, 404 included, answers what it answers with harmless names."""
    given, _, _ = fixtures.load()
    ref, model = HOSTILE
    state = given.state.value
    assert state is not None
    evil = replace(
        given,
        state=Reading(
            StateView(tuple(replace(job, ref=ref, model=model) for job in state.jobs), ()), NOW
        ),
        models={"workstation": Reading(HostModels({model: 1}, {model: 1}), NOW)},
    )

    async def answers(collector: Collector) -> tuple[Any, list[str]]:
        async with rig(collector) as r:
            snapshot = await r.get("/snapshot.json")
            assert snapshot.content_type == "application/json"
            others = [path for path in ROUTES if path != "/snapshot.json"]
            return json.loads(snapshot.text), [
                (await r.get(path)).text for path in (*others, UNKNOWN)
            ]

    async def scenario() -> None:
        snapshot, texts = await answers(Collector(evil))
        gpu = snapshot["bands"][0]
        assert gpu["hosts"][0]["models"][0]["name"] == model
        assert {(job["ref"], job["model"]) for job in gpu["waiting"]} == {(ref, model)}
        assert texts == (await answers(Collector(given)))[1]
        assert not [text for text in texts for name in HOSTILE if name in text]

    run(scenario)


def test_no_real_clock_outside_the_entry_point() -> None:
    for module in (server, page):
        path = Path(module.__file__ or "")
        assert clock_violations(path.name, path.read_text(encoding="utf-8")) == []


# --- the entry point ---------------------------------------------------------------------------------------------


@pytest.fixture
def served(monkeypatch: pytest.MonkeyPatch) -> dict[str, Any]:
    """Stub web.run_app (never binds) and record the app and the arguments it is given."""
    seen: dict[str, Any] = {}
    monkeypatch.setattr(entry.web, "run_app", lambda app, **kwargs: seen.update(kwargs, app=app))
    return seen


def fake_readers(monkeypatch: pytest.MonkeyPatch, load_settings: Any, live_collector: Any) -> None:
    """Stand-ins for the two modules live mode loads."""
    readers = SimpleNamespace(live_collector=live_collector)
    monkeypatch.setitem(sys.modules, "pastore.dashboard.readers", readers)
    settings = SimpleNamespace(load_settings=load_settings)
    monkeypatch.setitem(sys.modules, "pastore.dashboard.settings", settings)


async def fetch(app: web.Application, path: str, host: str = "localhost") -> tuple[int, str]:
    runner, url = await serve(app)
    try:
        async with (
            aiohttp.ClientSession() as session,
            session.get(url + path, headers={"Host": host}) as reply,
        ):
            return reply.status, await reply.text()
    finally:
        await runner.cleanup()


def test_fixture_mode_serves_the_recorded_snapshot_as_sample_data(
    tmp_path: Path, served: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """`sample` is forced to true even when the file says false, and the live readers are never even imported."""
    monkeypatch.setitem(sys.modules, "pastore.dashboard.readers", None)
    recorded = {**fixtures.load()[2], "sample": False}
    path = tmp_path / "recorded.json"
    path.write_text(json.dumps({"snapshot": recorded}), encoding="utf-8")
    assert entry.main(["--fixture", str(path)]) == 0
    assert (served["host"], served["port"]) == ("127.0.0.1", 11437)
    assert served["handler_cancellation"] is True
    assert served["shutdown_timeout"] == entry.SHUTDOWN_TIMEOUT_S == 1.0
    status, text = asyncio.run(fetch(served["app"], "/snapshot.json"))
    assert (status, json.loads(text)) == (200, {**recorded, "sample": True})


def test_live_mode_wires_the_readers_the_settings_names_and_the_log(
    served: dict[str, Any], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    given: list[Any] = []
    collector = Collector()

    def load_settings(path: Path | None) -> Settings:
        given.append(path)
        return Settings(names=("dash-box",))

    def live_collector(policy: Path, settings: Settings, home: Path) -> Collector:
        given.append((policy, settings.names, home))
        return collector

    fake_readers(monkeypatch, load_settings=load_settings, live_collector=live_collector)
    argv = ["--policy", "p.yaml", "--settings", "d.yaml", "--host", "127.0.0.2", "--port", "0"]
    assert entry.main(argv) == 0
    assert given == [Path("d.yaml"), (Path("p.yaml"), ("dash-box",), Path.home())]
    assert (served["host"], served["port"]) == ("127.0.0.2", 0)

    async def scenario() -> None:
        assert (await fetch(served["app"], "/", "dash-box"))[0] == 200

    asyncio.run(scenario())
    assert capsys.readouterr().out.splitlines()[-1] == "GET /"
    assert collector.calls == []


def silent(given: Inputs) -> Inputs:
    """The fixture with its dispatcher gone quiet."""
    view = given.state.value
    assert view is not None
    return replace(given, state=replace(given.state, value=replace(view, beat=None)))


def test_each_warning_is_in_the_snapshot_while_it_lasts_and_in_the_log_once() -> None:
    given, now, expected = fixtures.load()
    log: list[str] = []
    build = entry.warned(build_snapshot, Limits(), log.append)

    def kinds(inputs: Inputs) -> list[tuple[Any, Any]]:
        snapshot: Any = build(inputs, now)
        return [(row["kind"], row["new"]) for row in snapshot["warnings"]]

    usual = ["model-over-ask", "job-waiting"]
    assert kinds(given) == [(kind, True) for kind in usual]
    assert {**build(given, now), "warnings": None} == {**expected, "warnings": None}
    assert build(given, now)["warnings"] == fixtures.recorded_warnings()
    assert kinds(silent(given))[0] == ("scheduler-down", True)
    assert kinds(silent(given))[0] == ("scheduler-down", False)
    assert kinds(given) == [(kind, False) for kind in usual]
    assert [json.loads(line.removeprefix("warning "))["kind"] for line in log] == [
        *usual,
        "scheduler-down",
    ]
    assert kinds(silent(given))[0] == ("scheduler-down", True), "it ended, so it is new again"
    assert len(log) == 4


def test_live_mode_serves_the_warnings_and_reads_no_use_of_the_second_machine(
    served: dict[str, Any],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    given, now, _ = fixtures.load()
    collector = Collector(replace(given, usage={"workstation": given.usage["workstation"]}))
    monkeypatch.setattr(
        entry, "_now", lambda: now
    )  # the recorded readings are current at their own time
    fake_readers(
        monkeypatch,
        load_settings=lambda path: Settings(limits=Limits(1, 10)),
        live_collector=lambda policy, settings, home: collector,
    )
    assert entry.main(["--policy", "p.yaml"]) == 0
    status, text = asyncio.run(fetch(served["app"], "/snapshot.json"))
    snapshot = json.loads(text)
    reasons = {row["name"]: row["reason"] for row in snapshot["sources"]}
    assert status == 200
    assert reasons[f"usage:{EXECUTOR}"] == "not measured"
    waits = {row["limit"] for row in snapshot["warnings"] if row["kind"] == "job-waiting"}
    assert waits == {1.0}, "the settings' own limit"
    lines = [line for line in capsys.readouterr().out.splitlines() if line.startswith("warning ")]
    assert len(lines) == len(snapshot["warnings"]) > 0


@pytest.mark.parametrize("argv", [[], ["--policy", "p", "--fixture", "f"], ["--settings", "s"]])
def test_exactly_one_source_is_required(argv: list[str], served: dict[str, Any]) -> None:
    with pytest.raises(SystemExit) as info:
        entry.main(argv)
    assert info.value.code == 2 and served == {}


def test_settings_with_a_fixture_are_refused(served: dict[str, Any]) -> None:
    with pytest.raises(SystemExit):
        entry.main(["--fixture", "f", "--settings", "s"])
    assert served == {}


@pytest.mark.parametrize("text", [None, "not json", "[]", '{"snapshot": 3}'])
def test_a_fixture_that_does_not_load_exits_2(
    text: str | None, tmp_path: Path, served: dict[str, Any], capsys: pytest.CaptureFixture[str]
) -> None:
    path = tmp_path / "recorded.json"
    if text is not None:
        path.write_text(text, encoding="utf-8")
    assert entry.main(["--fixture", str(path)]) == 2
    err = capsys.readouterr().err
    assert err.startswith("pastore dashboard: ") and err.count("\n") == 1 and served == {}


def test_a_policy_that_does_not_load_exits_2(
    served: dict[str, Any], monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def refuse(*args: Any) -> None:
        raise PolicyError("version must be 2")

    fake_readers(monkeypatch, load_settings=lambda path: Settings(), live_collector=refuse)
    assert entry.main(["--policy", "p.yaml"]) == 2
    assert "version must be 2" in capsys.readouterr().err and served == {}
