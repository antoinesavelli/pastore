# pastore: status

**Stage: in use.** Runs on both machines. The read-only dashboard page is installed (2027-01-01). Background jobs on the executor are built, but not installed.
**Waiting on owner:** finish setting up the executor's background jobs; accept or change the dashboard's checks (18 to 23, 26, 27).
**Stage history:** design 2026-10-24; building 2026-10-25; in use 2026-10-31

Public status. Edit in place; decisions are in `docs/DECISIONS.md`, the spec in `docs/DESIGN.md`. The owner keeps an
operations log (what is listed, what is live, dated runs) outside this repository.

**Where it stands.** v5 is built and runs on the owner's two machines: the dispatcher (`pastore.service`) and the Ollama
front door (`pastore-gateway.service`, `:11434`) are user services on the workstation, and a local forward
(`pastore-executor-link.service`) reaches the second Ollama host. It is a single-user tool. The real `policy.yaml` is
private and gitignored; `policy.example.yaml` is the placeholder the repo ships.

**Tests.** About 2,200 tests (2,229 on 2026-12-31, on the branch of phase 10), all against fakes: no test touches a real GPU, a real Ollama
or real systemd. ruff, `ruff format --check` and `mypy --strict` are clean. v5 was built in units by AI coding agents,
each unit checked by a separate fresh reviewer against the tests and checks; the owner decides what is listed.

## Phases

| Phase | State |
|---|---|
| 1, 2 Rename to pastore (R31); shared types and state schema v2 | Done |
| 3a The gateway: priority by source, per-host slots, `/pastore/status` | Done |
| 3b The fleet dispatcher: placement, N runs per host, `no-fit`, `executor-down` | Done |
| 4a, 4b Second-host preparation and bring-up, the local forward (R26) | Done |
| 5a Interruption tests (R34) and the foreign-workload watch (R35) | Done |
| 5 Consumers, listing and activation (R29) | Done |
| 6, 6b Review and fix rounds with fresh reviewers; hardening from the owner's answers (D-050, D-052) | Done |
| 7 Audit | Run 2026-12-29; fixes in D-068 and D-069 |
| 8 Soak and close | Remaining |
| 9 CPU jobs on the workstation (R36, D-072) | Built and audited on a branch; the audit's findings fixed or listed as left in D-072; merged 2026-12-30; the dispatcher and the gateway run it since their restart of 2026-12-31. Check 16 run live that day: the share set to 4 CPUs and 8 GiB, a first CPU job (a project's test suite, 2 CPUs and 2 GiB) passed its contract test, was listed and ran once to `done`; its scope showed `CPUQuota` 200%, `MemoryMax` 2 GiB and no swap, read back from systemd and the cgroup files, its process had neither session variable and an empty `CUDA_VISIBLE_DEVICES`, and no `pastore-*` scope or failed unit was left. That a GPU fault does not hold a CPU job is shown by test only: there was none during the run |
| 10 CPU jobs on the executor first (R37, D-073 to D-075) | Built on a branch on 2026-12-31, with tests against a scripted ssh and systemd; the findings of two audits are fixed or listed as left in D-073 to D-075; merged 2026-12-31. Two more reviews, of the job runner before its install (2027-01-01), are answered in D-084, merged the same day. Live since 2027-01-02: set up on the second host by the owner (`deploy/SECOND_HOST_JOBS.md`), with a share of 2 CPUs and 8 GiB. Two listed test suites ran there to `done` (172 s and 176 s; memory peaks 566 and 469 MB). Check 17: the restricted key, the limits read back from systemd and the kernel, the results and the clean-up passed, and so did the drill of a trouble signal the same day: a made-up signal stopped the run there 20 s after its bad line, the job went on on the workstation uncharged, the host got nothing for 15 min and was then used again. A real signal of the watched workload has not been seen with a job there |
| 11 The dashboard, read-only page (design section 8, D-076) | Built on a branch, on sample data and fakes; merged 2026-12-31. Installed on the workstation 2027-01-01: its user unit, its private settings and a forward for the owner's own devices; the page and its data answer on live data. Checks 18 to 23 and kill lines 5 and 6 wait for the owner. Not built: any control |
| 12 The dashboard: the coding sessions' line, warnings on the page (R46, R47, D-078); the look of the owner's site (D-079) | Built, against fakes; merged 2026-12-31 and installed with row 11. The second host's whole-machine use is not read (R45 withdrawn, D-080). The first screen in the layout of other queue dashboards, with a tick box per machine, load graphs, a queue table and a timeline (D-081 to D-083), merged 2027-01-01. Checks 26 and 27 wait for the owner. Not built: warnings sent to a phone |

## Open items

- **The second host's whole-machine use on the dashboard (D-080):** not read. To add: one read-only word in the job
  program of R37, so the figures come through pastore's restricted key.
- The live interruption drill (check 14) and the soak run in Phase 8.
- The foreign-workload watch windows and limits have no baseline and are the owner's to revisit (check 15).
- `dispatcher.py` has a weak maintainability index in the owner's scorecard.
- The job results of one consumer are written only at the end of a run, so its "resumable" is nominal.
- A few Ollama read routes (account and status information) stay open to LAN peers; the gateway does not filter them.
- Also open: check 3's top level (Reins) has not been exercised live; the workstation stays at 1 model and 1 slot
  through the soak (D-047, D-050 (2)); `pastore add` drops comments from `policy.yaml` (`render_policy` writes
  canonical text).
- R11 reads compute processes only, so graphics-only GPU users (most games) never hold batch; whether to watch them
  too is the owner's call. The check reads the text of a process's executable link, which does not say in whose
  mount namespace the path lies: a container's `/usr/local/bin/ollama` would pass; comparing device and inode would
  close it (D-058, D-069).
- Check 13 has no recorded result, and check 12 is to be repeated once the watched workload is up, so kill line 1 is
  unread; the reviews for kill lines 2 and 4 are waived (D-070).
- The contract test has no scenario that reaches the reader (D-060 was found on a live run).
- R37 has run against no real second host: how `RuntimeMaxSec` ends a job there, and the whole SSH path are unmeasured (D-073). With a share set,
  every listed CPU job whose task does not say `hosts: [workstation]` goes there first, pastore's own test suite
  included.
