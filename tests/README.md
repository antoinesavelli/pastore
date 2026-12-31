# tests/ - Area Map

Tests for pastore. No test touches the real GPU, the real Ollama, real systemd or the real ~/.local/state/pastore: state and output directories come from pytest's tmp_path, Ollama is `pastore/fake_ollama.py` (the same fake `check --contract` uses), host commands go through tests/fakes.py's RecordingRunner, time through FakeClock.

| File | What it pins |
|---|---|
| `fakes.py` | `FakeClock` and `RecordingRunner` test doubles (a helper, not a test) |
| `test_fakes.py` | `pastore/fake_ollama.py` and `fakes.py` behave as documented |
| `test_policy.py` | `policy.yaml` parsing, the optional `watch:` section (validation, render round trip with backslashes), the optional `gateway_names:` list, the tracked `policy.example.yaml`, last-good on parse error, `add`/`remove` diffs |
| `test_policy_watch.py` | The `watch:` parser and renderer and the shared field helpers, each imported directly: render then parse round trip, section layout, `check_fields` messages and their order, `yaml_key` and `quote` |
| `test_manifest.py` | `gpu-tasks.yaml` schema, the argv/cwd path rule, per-task fingerprints |
| `test_state.py` | SQLite schema, `user_version` mismatch refusal, rows of the retired watch names kept and ignored, the dispatcher lock, heartbeat, reset, transactions |
| `test_cli.py` | The CLI surface and its exit codes; `status` lines from state and from the gateway's `/pastore/status` |
| `test_checks.py` | Each pre-start check and its closed-list idle reason |
| `test_runner.py` | Run directories, the `systemd-run --user` scope argv, timeouts, stop, leftover-scope recovery |
| `test_contract.py` | The three contract scenarios against the fake Ollama |
| `test_dispatcher.py` | Ordering, N runs per host, placement, each host's own max_models, parallel and context, checks 8 and 9, run-now, stop, attempts, crash accounting, events |
| `test_dispatcher_gateway_outage.py` | D-050 (4): a non-ok end with the gateway unreachable, or restarted since the run began, is `stopped` with `ollama-down` and not charged; a 404, bad JSON or an old, naive or missing `started_at` is charged as before; a lost executor keeps priority; a clean end never reads the status page |
| `test_dispatcher_tick_bound.py` | D-050 (6): the 60 s SIGALRM tick bound over the real `serve`: an overrun is a `tick-error`, a start, an end or a stop in progress finishes first, a running job is never touched, the timer is disarmed before the nap, a pending run-now survives an overrun, the handlers are restored |
| `test_retention.py` | D-050 (7): run folders older than 30 days are deleted except each pair's latest; the run rows stay |
| `test_placement.py` | The R25 fit rule with D-041 (KV per slot, loaded size), preference order, check 8 |
| `test_cpu_jobs.py` | R36, CPU jobs end to end: the manifest's `needs`, a host's share for jobs, the task-only listing, the scope limits and the hidden systemd variables, the fit rule, the `stop` and `oom` contract scenarios (over real child processes, and over scripted ones for order and timing), the dispatcher's placement and run end, the CLI (the gateway's refusal is in `test_gateway_server.py`) |
| `test_hosts.py` | `/api/tags`, `/api/ps`, `/api/show` parsing, the executor probe, HTTP failure modes → idle reasons (check 9) |
| `interrupt_harness.py` | A real dispatcher process on a temp home with stubbed host and HTTP, for the R34 kill tests (a helper, not a test) |
| `test_interrupt_dispatcher_kill.py` | R34, check 14: a SIGKILLed dispatcher's run recovers uncharged, then charged on the second crash (D-012); an orphaned harness exits |
| `test_interrupt_reboot.py` | R34, check 14: a reboot with a running row and no scope; stale meta dropped; the crash streak across two losses and a `done` between them |
| `test_interrupt_executor_link.py` | R34, check 14: a run cut by a dropped executor link is `stopped`, uncharged and placed again (D-045) |
| `test_interrupt_oom.py` | R34, check 14: an OOM-killed job is charged and logged `oom` from the kernel log of its scope |
| `test_interrupt_gateway.py` | R34, check 14: a gateway killed mid-stream fails its callers at once; one stopped with SIGTERM mid-stream exits and ends both callers within seconds; the restart has every slot free (run over the tracked `policy.example.yaml`) |
| `test_interrupt_state_write.py` | R34, check 14: a write cut mid-transaction leaves `PRAGMA integrity_check` ok; a hot journal is rolled back on open |
| `test_workload_watch.py` | R35, check 15: journal parsing, the configured signals, disruptions, overlap windows and watch statuses |
| `test_workload_wiring.py` | R35, check 15: the watch in the tick (dedupe, the `<4>` alert, never blocks work, `off` with no `watch:` section), `pastore status` lines, `ack-workload`, a state holding the retired watch rows |
| `test_invariants.py` | Source scans: never sudo, never ssh (`test_invariant_never_ssh`: no module under `pastore/` builds an ssh command; D-020, D-021, R26), no real clock outside `cli.py`; the closed idle-reason list |
| `test_gateway_invariants.py` | The sudo and clock scans over `pastore/gateway/`; only its `__main__.py` binds the real clock; `test_invariant_gateway_imports_no_dispatcher_write_path`: the gateway loads no dispatcher-only module (R20) |
| `test_gateway_attribution.py` | Source levels against a fake `/proc` (plus real-`/proc` cases), with the rules of the tracked `policy.example.yaml`: peer rules, own-host addresses, the 20 ms budget, the pid cache under threads |
| `test_gateway_queue.py` | Per-host slots, level then FIFO, hang-up removal, starvation reported once, forged or double release |
| `test_gateway_server.py` · `gateway_fakes.py` | Byte-equal pass-through, gating, routing by level and run host, journal lines, `/pastore/status`, hang-ups, the `Host` name check, the body room, the client stall limit · an Ollama-like aiohttp fake and a scripted attribution (helpers, not tests) |
| `test_gateway_main.py` | The gateway entry point refuses a bad policy, falls back to the last good copy and serves with handler cancellation and a 1 s shutdown timeout; `deploy/pastore-gateway.service` points `--policy` at `policy.yaml` under its `WorkingDirectory` (`%h/pastore`) and the tracked `policy.example.yaml` loads |
| `test_deploy_units.py` | `deploy/pastore.service` (the dispatcher's user unit): `ExecStart` runs the repo's `.venv` python with `WorkingDirectory` the repo, `Restart=on-failure`, `RestartSec`, the start limit, no `OnFailure=` line, `WantedBy=default.target`, no `User=`, no sudo; `deploy/pastore-gateway.service` (restart policy, 2G cap, bind `0.0.0.0:11434`) and `deploy/pastore-executor-link.service` (one loopback forward, `ExitOnForwardFailure`, never gives up) |
| `test_dashboard_snapshot.py` · `dashboard_fixtures.py` · `fixtures/dashboard/current.json` | The pure snapshot function (R39 to R42): the recorded fixture, stale and unread sources, sums with an unknown part, the estimate beside the counted need, a silent dispatcher, names and numbers only · the fixture loader and its variants (helpers, not tests) · the recorded inputs and their expected snapshot, also the sample data of the preview |
| `test_dashboard_readers.py` | The live readers over a pretend machine (tmp_path files, scripted HTTP and `nvidia-smi`): `dashboard.yaml`, the job list and recent runs, the front door's counts, the memory needs as the dispatcher counts them, CPU rates, cgroups, the last good reading, at most one ask per model server in 15 s, the database left untouched after 100 collections |
| `test_dashboard_server.py` | The aiohttp app, the page and the entry point (R43): GET only, the four headers, the `Host` check, one shared collection off the event loop, 503 on a failing collector, a page with nothing inline, hostile names kept as text |
| `test_dashboard_end_to_end.py` | The three parts joined: a pretend machine through the real readers, snapshot and app; a bad settings file or policy stops the start with exit 2 |
| `test_dashboard_invariants.py` | Source scans over `pastore/dashboard/` (R38): no `State` write method, no database handle, file write, lock or model route, only the read-only `State`; nothing else in pastore imports or loads it; never sudo; the real clock only in its `__main__.py` |
| `test_deploy_scripts.py` | The arithmetic of the hand-run `deploy/` scripts with injected input, no network or subprocess: `measure_ttfb.py` (check 10: p95, ms to first byte, warm-up, gateway minus direct), `measure_throughput.py` (check 11: tok/s, repeats and extras, the both-hosts overlap, added %), `sample_executor.py` (check 12: sample parsing, derived rates, ping loss and percentiles, phase windows, the health-unit counts through the given up and down texts, and the `--ssh-host`, `--ping-host`, `--iface`, `--reach-unit`, `--up-text`, `--down-text` arguments with generic defaults) |
| `test_prepush.py` | `.githooks/pre-push` refuses unpublished commits, file paths and tag messages that name a data disk (D-057, D-069); `gitleaks` and `findmnt` are stubbed |
