"""`python -m pastore.dashboard`: bind the real clock and stdout, then serve the live readers' snapshot or a recorded one.

Depends on: pastore.dashboard.server, .shapes, .snapshot, .rules and .remote, pastore.policy, aiohttp.web; pastore.dashboard.readers and .settings in live mode only.
"""

import argparse
import json
import sys
from collections.abc import Callable
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path

from aiohttp import web

from pastore.dashboard.remote import live_link, with_executor
from pastore.dashboard.rules import Alert, log_line, warnings
from pastore.dashboard.server import make_app
from pastore.dashboard.shapes import Build, Collect, Inputs, Limits, Reading, Snapshot
from pastore.dashboard.snapshot import build_snapshot
from pastore.policy import PolicyError

# As in the gateway: aiohttp waits this long for open requests on SIGTERM, then cancels them; 0 would mean no limit.
SHUTDOWN_TIMEOUT_S = 1.0


def _log(line: str) -> None:
    print(line, flush=True)


def _now() -> datetime:
    return datetime.now(UTC)


def warned(build: Build, limits: Limits, log: Callable[[str], None]) -> Build:
    """The build function with the current warnings added to its snapshot; each is logged once, when it begins."""
    active: tuple[Alert, ...] = ()

    def built(inputs: Inputs, now: datetime) -> Snapshot:
        nonlocal active
        snapshot = build(inputs, now)
        active = warnings(snapshot, limits, active)
        for alert in active:
            if alert.new:
                log(log_line(alert))
        return {**snapshot, "warnings": [asdict(alert) for alert in active]}

    return built


def _live(policy: Path, settings_path: Path | None) -> tuple[Collect, Build, tuple[str, ...]]:
    """The live readers, with the second machine's when an alias is set, the snapshot with its warnings, and the host names of the settings file."""
    from pastore.dashboard.readers import live_collector
    from pastore.dashboard.settings import load_settings

    settings = load_settings(settings_path)
    collect = live_collector(policy, settings, Path.home())
    if settings.executor_ssh:
        collect = with_executor(collect, live_link(settings.executor_ssh, _now).read)
    return collect, warned(build_snapshot, settings.limits, _log), settings.names


def _recorded(path: Path) -> tuple[Collect, Build, tuple[str, ...]]:
    """The file's `snapshot` object, always marked as sample data; nothing live is read."""
    raw = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict) or not isinstance(raw.get("snapshot"), dict):
        raise ValueError(f"{path} has no `snapshot` object")
    snapshot: Snapshot = {**raw["snapshot"], "sample": True}
    nothing = Inputs(hosts=(), state=Reading(), calls=Reading(), sample=True)
    return lambda now: nothing, lambda inputs, now: snapshot, ()


def _arguments(argv: list[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m pastore.dashboard", description="pastore's read-only dashboard."
    )
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--policy", type=Path, help="v2 policy: serve live readings")
    source.add_argument("--fixture", type=Path, help="serve this file's snapshot as sample data")
    parser.add_argument("--settings", type=Path, help="dashboard.yaml, with --policy only")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=11437)
    args = parser.parse_args(argv)
    if args.fixture and args.settings:
        parser.error("--settings goes with --policy, not with --fixture")
    return args


def main(argv: list[str] | None = None) -> int:
    """Serve until stopped; exit 2 when the policy, the settings or the fixture does not load."""
    args = _arguments(argv)
    try:
        if args.fixture:
            collect, build, names = _recorded(args.fixture)
        else:
            collect, build, names = _live(args.policy, args.settings)
    except (OSError, ValueError, PolicyError) as exc:
        print(f"pastore dashboard: {' '.join(str(exc).split())}", file=sys.stderr)
        return 2
    app = make_app(collect, build, _now, names, _log)
    _log(f"dashboard listening {args.host}:{args.port} source={args.fixture or args.policy}")
    web.run_app(
        app,
        host=args.host,
        port=args.port,
        handler_cancellation=True,
        shutdown_timeout=SHUTDOWN_TIMEOUT_S,
        access_log=None,
        print=None,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
