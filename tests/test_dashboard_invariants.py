"""The dashboard's invariants (R38, R39): it only reads the job database, nothing else in pastore depends on it, never sudo, no real clock outside its entry point.

Depends on: tests.test_invariants (the scanners), the source files under pastore/, pastore.state.State, and a python subprocess.
"""

import ast
import subprocess
import sys
from pathlib import Path

from pastore import cli
from pastore.dashboard.shapes import DISPATCHER_SILENT_AFTER, UNSEEN
from pastore.state import State
from tests.test_invariants import clock_violations, sudo_violations

ROOT = Path(__file__).resolve().parent.parent
PACKAGE = ROOT / "pastore"
DASHBOARD = PACKAGE / "dashboard"
CLOCK_ALLOWED = {"__main__.py"}
# The State methods that only read. Any other public State method, a later one included, counts as a write.
STATE_READS = {
    "close",
    "ended_runs",
    "executor_runs",
    "get_job",
    "get_run",
    "has_contract_pass",
    "has_event",
    "idle_reason",
    "jobs_with_status",
    "last_heartbeat",
    "last_run",
    "latest_run_ids",
    "recent_events",
    "run_now_requested",
    "runs_with_status",
    "stop_requested",
    "unacked_workload_overlaps",
    "workload_watch",
}
STATE_WRITES = {name for name in vars(State) if not name.startswith("_")} - STATE_READS
# What the dashboard may import by name, and only under that name, from the modules that could write or send.
GUARDED = {
    "pastore.state": {"RunRow", "State", "StateError", "default_paths", "open_state"},
    "pastore.hosts": {
        "PROBE_TIMEOUT_S",
        "HostError",
        "HttpJson",
        "KvShape",
        "executor_reason",
        "http_json",
        "kv_shape",
        "model_sizes",
        "ps_sizes",
    },
    "sqlite3": set[str](),
}
WRITES = {
    "_conn",
    "chmod",
    "commit",
    "connect",
    "execute",
    "executemany",
    "executescript",
    "mkdir",
    "rename",
    "rmdir",
    "symlink_to",
    "touch",
    "unlink",
    "write",
    "write_bytes",
    "write_text",
}
BUILTIN_WRITES = {"open", "getattr", "setattr", "exec", "eval", "__import__"}
# The only prints to anywhere but standard output: the start-up error, the policy cache's log line, and the fixed
# script to the ssh child (D-077).
PRINTS_TO = {("__main__.py", "sys.stderr"), ("readers.py", "sys.stderr"), ("remote.py", "stdin")}
PROBE = (
    "import sys\n"
    "import pastore.cli\n"
    "import pastore.gateway.__main__\n"
    "print('\\n'.join(sorted(n for n in sys.modules if n.startswith('pastore.dashboard'))))\n"
)


def _sources() -> list[Path]:
    files = sorted(DASHBOARD.glob("*.py"))
    assert files, "no dashboard sources found"
    return files


def _is_true(node: ast.expr) -> bool:
    return isinstance(node, ast.Constant) and node.value is True


def _import_violations(node: ast.Import | ast.ImportFrom) -> list[str]:
    """Imports that hand the dashboard a way to write: anything of pastore.state, pastore.hosts or sqlite3 off their short lists, or under another name."""
    if isinstance(node, ast.Import):
        # plain `import sqlite3` is allowed: every use of it but `sqlite3.Error` is caught as an attribute
        return [
            a.name for a in node.names if a.name in {"pastore", "pastore.state", "pastore.hosts"}
        ]
    module = node.module or ""
    if module == "pastore":
        return [f"pastore.{a.name}" for a in node.names if f"pastore.{a.name}" in GUARDED]
    allowed = GUARDED.get(module)
    if allowed is None:
        return []
    return [
        f"{module}.{a.name}" + (f" as {a.asname}" if a.asname else "")
        for a in node.names
        if a.name not in allowed or a.asname
    ]


def _read_only_names(tree: ast.AST) -> set[int]:
    """The nodes handed to a call that also passes readonly=True."""
    found: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and any(
            k.arg == "readonly" and _is_true(k.value) for k in node.keywords
        ):
            found |= {id(n) for n in [node.func, *node.args]}
    return found


def _use_violations(node: ast.AST, read_only: set[int]) -> list[str]:
    """One node that writes or could: a write method, a file write, a raw database handle, a model route, a lookup by name."""
    if isinstance(node, ast.Attribute):
        raw_sqlite = isinstance(node.value, ast.Name) and node.value.id == "sqlite3"
        if node.attr in STATE_WRITES | WRITES or (raw_sqlite and node.attr != "Error"):
            return [f".{node.attr}"]
    if isinstance(node, ast.Name) and isinstance(node.ctx, ast.Load):
        if node.id in BUILTIN_WRITES:
            return [node.id]
        if node.id == "open_state" and id(node) not in read_only:
            return ["open_state without readonly=True"]
    if isinstance(node, ast.Constant) and isinstance(node.value, str) and "/api/" in node.value:
        return ["a model server route"]
    return []


def _print_violations(name: str, node: ast.AST) -> list[str]:
    """A print into a file or a pipe, which writes as `.write` does, anywhere but the places PRINTS_TO names."""
    if not (
        isinstance(node, ast.Call) and isinstance(node.func, ast.Name) and node.func.id == "print"
    ):
        return []
    targets = [ast.unparse(k.value) for k in node.keywords if k.arg in ("file", None)]
    return [f"print to {target}" for target in targets if (name, target) not in PRINTS_TO]


def state_write_violations(name: str, text: str) -> list[str]:
    """Every way this scan knows for dashboard source to write state, files or a model request (R38)."""
    tree = ast.parse(text)
    read_only = _read_only_names(tree)
    found = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import | ast.ImportFrom):
            found += [f"{name}:{node.lineno}: import {v}" for v in _import_violations(node)]
        else:
            found += [f"{name}:{node.lineno}: {v}" for v in _use_violations(node, read_only)]
            found += [f"{name}:{node.lineno}: {v}" for v in _print_violations(name, node)]
    return found


def dashboard_imports(name: str, text: str, package: str) -> list[str]:
    """Import and ImportFrom nodes anywhere in the source, function bodies included, that name pastore.dashboard."""
    found = []
    for node in ast.walk(ast.parse(text)):
        if isinstance(node, ast.Import):
            targets = [a.name for a in node.names]
        elif isinstance(node, ast.ImportFrom):
            parts = package.split(".")[: len(package.split(".")) - max(node.level - 1, 0)]
            base = ".".join((parts if node.level else []) + ([node.module] if node.module else []))
            targets = [base] + [f"{base}.{a.name}" for a in node.names]
        else:
            continue
        found += [
            f"{name}:{node.lineno}: {t}"
            for t in targets
            if t == "pastore.dashboard" or t.startswith("pastore.dashboard.")
        ]
    return found


def test_invariant_never_sudo_in_dashboard() -> None:
    """No dashboard source builds a sudo/pkexec or system-manager systemd command."""
    assert [v for p in _sources() for v in sudo_violations(p.name, p.read_text())] == []


def test_invariant_no_real_clock_in_dashboard_outside_its_entry_point() -> None:
    """Only the dashboard entry point binds the real clock; the readers, the snapshot and the server take it injected."""
    found = [
        v
        for p in _sources()
        if p.name not in CLOCK_ALLOWED
        for v in clock_violations(p.name, p.read_text())
    ]
    assert found == []


CAUGHT = (
    "def f(state):\n    state.request_stop('now')\n",
    "def f(state):\n    state.rerun('a', 'b')\n",
    "def f(state):\n    state._conn.execute('DELETE FROM jobs')\n",
    "def f(state):\n    getattr(state, 'request_stop')('now')\n",
    "import sqlite3\nc = sqlite3.connect('state.db')\n",
    "from sqlite3 import connect\n",
    "from pastore.state import reset\n",
    "from pastore.state import DispatcherLock\n",
    "from pastore.state import open_state as o\n",
    "import pastore.state\n",
    "from pastore import state\n",
    "import pastore\n",
    "from pastore.hosts import read_host\n",
    "s = open_state(paths)\n",
    "s = open_state(paths, readonly=False)\n",
    "f = partial(open_state, paths)\n",
    "Path('policy.yaml').write_text('x')\n",
    "open('policy.yaml', 'w')\n",
    "print('x', file=handle)\n",
    "print('x', **how)\n",
    "http_json(url + '/api/generate', {}, 5)\n",
)
ALLOWED = (
    "import sqlite3\nfrom pastore.state import State, open_state\n"
    "from pastore.hosts import http_json, ps_sizes\n"
    "REASONS = ((sqlite3.Error, 'not readable'),)\n"
    "f = partial(open_state, paths, readonly=True)\n"
    "s = open_state(paths, readonly=True)\n"
    "rows = s.runs_with_status('running')\nlast = s.ended_runs(10)\ns.close()\n"
    "text = Path('/proc/stat').read_text()\n"
    "answer = http_json(base + '/pastore/status', None, 2)\n"
)


def test_invariant_dashboard_only_reads_the_job_database() -> None:
    """The dashboard has no State write method, no database handle of its own, no file write, no lock, no model route, and only the read-only State (R38)."""
    assert {"upsert_job", "insert_run", "request_stop", "rerun", "ack", "heartbeat"} <= STATE_WRITES
    missed = [text for text in CAUGHT if not state_write_violations("x.py", text)]
    assert missed == []
    assert state_write_violations("x.py", ALLOWED) == []
    assert state_write_violations("remote.py", "print(script, file=stdin)\n") == []
    assert state_write_violations("remote.py", "print(script, file=sys.stderr)\n")
    assert [v for p in _sources() for v in state_write_violations(p.name, p.read_text())] == []


def test_the_dashboard_judges_the_dispatcher_by_the_command_lines_own_limit() -> None:
    assert DISPATCHER_SILENT_AFTER == cli.HEARTBEAT_STALE
    assert f"else '{UNSEEN}'" in Path(cli.__file__).read_text()


def test_invariant_nothing_else_in_pastore_depends_on_the_dashboard() -> None:
    """The dispatcher and the front door neither import the dashboard nor load it, so removing it changes neither (R39)."""
    assert dashboard_imports("x.py", "def f():\n    import pastore.dashboard.server\n", "pastore")
    assert dashboard_imports("x.py", "from pastore import dashboard\n", "pastore")
    assert dashboard_imports("x.py", "from . import dashboard\n", "pastore")
    assert dashboard_imports("x.py", "from ..dashboard.shapes import Inputs\n", "pastore.gateway")
    assert not dashboard_imports(
        "x.py", "from pastore import spec\nimport pastore.state\n", "pastore"
    )
    others = [p for p in sorted(PACKAGE.rglob("*.py")) if DASHBOARD not in p.parents]
    assert others, "no pastore sources found outside the dashboard"
    found = [
        v
        for p in others
        for v in dashboard_imports(
            str(p.relative_to(PACKAGE)),
            p.read_text(),
            ".".join(p.parent.relative_to(ROOT).parts),
        )
    ]
    assert found == []
    probe = subprocess.run(
        [sys.executable, "-c", PROBE],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert probe.returncode == 0, probe.stderr
    assert probe.stdout.split() == []
