"""The dashboard's page as three constants, HTML, JavaScript and CSS: the script alone draws the snapshot, as text, never as markup.

Depends on: pastore.dashboard.shapes (the sample-data words).
"""

from pastore.dashboard.shapes import SAMPLE_DATA

PAGE = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>pastore: slots and use</title>
<link rel="stylesheet" href="/dashboard.css">
<script src="/dashboard.js" defer></script>
</head>
<body>
<header>
<h1>pastore: slots, what was asked, what is really used</h1>
<p id="asof">Loading the first data.</p>
<noscript><p>This page needs JavaScript to draw the data.</p></noscript>
</header>
<p id="sample" class="banner sample" hidden>{SAMPLE_DATA}</p>
<div id="notices">
<p id="problem" class="banner" role="status" hidden></p>
<section id="warnings" class="banner" role="status" hidden></section>
</div>
<p id="scheduler" role="status" hidden></p>
<main id="bands"></main>
<footer id="footer"></footer>
</body>
</html>
"""

SCRIPT = r""""use strict";

const VERSION = 1;
const POLL_MS = 5000;
const FETCH_LIMIT_MS = 25000;
const DASH = "\u2013";
const LEVELS = new Map([
  ["reins", "Reins"],
  ["webui", "web UI"],
  ["coding", "Claude coding"],
  ["corsu", "corsu tests and activity"],
  ["routine", "routine scheduled"],
  ["batch", "batch (background)"],
]);
let lastGood = null;

function el(tag, cls, ...kids) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  for (const kid of kids) {
    node.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return node;
}

function when(iso) {
  const at = new Date(iso);
  if (!iso || Number.isNaN(at.getTime())) return "an unknown time";
  const today = at.toDateString() === new Date().toDateString();
  if (today) return at.toLocaleTimeString();
  return at.toLocaleString([], { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" });
}

function since(iso, now) {
  const minutes = Math.floor((new Date(now) - new Date(iso)) / 60000);
  return minutes >= 0 ? `${when(iso)} (${span(minutes)})` : when(iso);
}

function span(minutes) {
  const hours = Math.floor(minutes / 60);
  const days = Math.floor(hours / 24);
  if (days) return `${days} d ${hours % 24} h`;
  return hours ? `${hours} h ${minutes % 60} min` : `${minutes} min`;
}

/* A stamp is any object with state, read_at and reason. Anything but current or stale counts as unread. */
function known(stamp) {
  return stamp.state === "current" || stamp.state === "stale";
}

function combine(...stamps) {
  return stamps.find((s) => !known(s)) || stamps.find((s) => s.state === "stale") || stamps[0];
}

function shown(value, stamp) {
  return known(stamp) && value !== undefined ? value : null;
}

function note(value, stamp, why) {
  const parts = [];
  if (value === null) parts.push(stamp.reason || why || "not measured");
  if (stamp.state === "stale") parts.push(`stale since ${when(stamp.read_at)}`);
  return parts.join(", ");
}

function tagged(value, text, stamp, why) {
  const words = note(value, stamp, why);
  const node = el("span", words ? "figure doubtful" : "figure", value === null ? DASH : text);
  if (words) node.append(el("span", "note", ` (${words})`));
  return node;
}

function figure(raw, unit, stamp, why) {
  const value = shown(raw, stamp);
  const word = value === 1 && unit === "CPUs" ? "CPU" : unit;
  return tagged(value, unit ? `${value} ${word}` : value, stamp, why);
}

function meter(kind, label, raw, limit, unit, stamp, why) {
  const value = shown(raw, stamp);
  const capped = limit !== null && limit !== undefined;
  const bar = el("div", "bar");
  if (value !== null && capped) {
    const fill = el("div", `fill ${kind}`);
    fill.style.width = `${value > 0 ? Math.min(100, (100 * value) / limit) : 0}%`;
    bar.append(fill);
  }
  const text = tagged(value, capped ? `${value} of ${limit} ${unit}` : `${value} ${unit}`, stamp, why);
  if (value !== null && capped && value > limit) text.append(el("strong", "", " over the limit"));
  return el("div", "meter", el("span", "label", label), bar, text);
}

function table(headings, rows) {
  const head = el("tr", "", ...headings.map((heading) => el("th", "", heading)));
  const body = rows.map((cells) => el("tr", "", ...cells.map((cell) => el("td", "", cell))));
  return el("table", "", el("thead", "", head), el("tbody", "", ...body));
}

/* A titled list from one source: unknown when that source is unread, so an unread list never looks empty. */
function listing(title, stamp, empty, headings, rows) {
  const part = el("section", "listing", el("h4", "", title));
  if (!known(stamp)) {
    part.append(el("p", "doubtful", `unknown (${note(null, stamp)})`));
    return part;
  }
  if (stamp.state === "stale") part.append(el("p", "doubtful", note(0, stamp)));
  part.append(rows.length ? table(headings, rows) : el("p", "quiet", empty));
  return part;
}

function facts(pairs) {
  const list = el("dl", "");
  for (const [name, value] of pairs) list.append(el("dt", "", name), el("dd", "", value));
  return list;
}

function frontDoor(calls) {
  const queued = Object.entries(calls.queued || {}).filter(([, count]) => count > 0);
  const names = queued.map(([level, count]) => `${LEVELS.get(level) || level} ${count}`);
  const pairs = [];
  if (known(calls)) {
    pairs.push(["Slots", figure(calls.slots, "", calls)]);
    pairs.push(["In use", figure(calls.in_flight, "", calls)]);
    pairs.push(["Free", figure(calls.free, "", calls)]);
    pairs.push(["Waiting", tagged(0, names.join(", ") || "none", calls)]);
    if (names.length) pairs.push(["Longest wait", figure(calls.oldest_wait_s, "seconds", calls)]);
  } else {
    pairs.push(["Slots and waiting", figure(null, "", calls)]);
  }
  pairs.push(["Single calls", calls.single_calls]);
  return el("section", "listing", el("h4", "", "Front door: calls to the models"), facts(pairs));
}

function gpuCard(host, jobs, now) {
  const { capacity, machine, real } = host;
  const models = host.models.map((model) => [
    model.name,
    figure(model.estimate_gib, "GiB", real, "estimate not known"),
    figure(model.ask_gib, "GiB", real, "not known"),
    figure(model.real_gib, "GiB", real),
  ]);
  const running = host.running.map((run) => [
    run.ref,
    run.model,
    since(run.started_at, now),
    figure(run.ask.estimate_gib, "GiB", real, "estimate not known"),
    figure(run.real.vram_gib, "GiB", real, "model not loaded now"),
  ]);
  const limit = capacity.vram_gib;
  const asked = combine(real, jobs);
  return el(
    "section",
    "card",
    el("h3", "", host.host),
    el("p", "", `Card: ${limit} GiB of graphics memory, loaded models at most: ${capacity.max_models}`),
    meter("ask", "Asked, as pastore counts it", host.ask.vram_gib, limit, "GiB", asked, "one model's ask is not known"),
    meter("real", "Really used by loaded models", real.vram_gib, limit, "GiB", real),
    meter("machine", "Whole machine", machine.vram_used_gib, machine.vram_total_gib, "GiB", machine),
    frontDoor(host.calls),
    listing(
      "Loaded models",
      real,
      "none loaded",
      ["Model", "Estimated before loading", "Counted by pastore", "Really used"],
      models,
    ),
    listing(
      "Model jobs running here",
      jobs,
      "none running",
      ["Job", "Model", "Running since", "Estimated", "Really used (by its model)"],
      running,
    ),
  );
}

function pair(cpus, memory) {
  return el("div", "", el("div", "", cpus), el("div", "", memory));
}

function askPair(ask, stamp) {
  const why = "ask not known";
  return pair(figure(ask.cpus, "CPUs", stamp, why), figure(ask.mem_gib, "GiB memory", stamp, why));
}

function realPair(real) {
  if (!known(real)) return figure(null, "", real);
  return pair(
    figure(real.cpus, "CPUs", real, real.cpus_note),
    figure(real.mem_gib, "GiB memory", real),
  );
}

function shareMeters(host, jobs) {
  const { capacity, ask, real, running } = host;
  if (!capacity.cpus && !capacity.mem_gib && !running.length) {
    return [el("p", "", "pastore's share: none on this machine")];
  }
  const used = combine(jobs, ...running.map((run) => run.real));
  const waitsFor = running.map((run) => run.real.cpus_note).find(Boolean);
  const why = "one job's ask is not known";
  return [
    el("p", "", `pastore's share: ${capacity.cpus} CPUs and ${capacity.mem_gib} GiB of memory`),
    meter("ask", "CPUs asked", ask.cpus, capacity.cpus, "CPUs", jobs, why),
    meter("real", "CPUs really used", real.cpus, capacity.cpus, "CPUs", used, waitsFor),
    meter("ask", "Memory asked", ask.mem_gib, capacity.mem_gib, "GiB", jobs, why),
    meter("real", "Memory really used", real.mem_gib, capacity.mem_gib, "GiB", used),
  ];
}

function cpuCard(host, jobs, now) {
  const { machine } = host;
  const running = host.running.map((run) => [
    run.ref,
    since(run.started_at, now),
    askPair(run.ask, jobs),
    realPair(run.real),
  ]);
  return el(
    "section",
    "card",
    el("h3", "", host.host),
    ...shareMeters(host, jobs),
    el("h4", "", "Whole machine: everything on it, not only pastore"),
    meter("machine", "CPUs busy", machine.cpus, machine.cpu_count, "CPUs", machine, machine.cpus_note),
    meter("machine", "Memory in use", machine.mem_used_gib, machine.mem_total_gib, "GiB", machine),
    listing(
      "CPU jobs running here",
      jobs,
      "none running",
      ["Job", "Running since", "Asked", "Really used"],
      running,
    ),
  );
}

function outsideCard(host) {
  const rows = host.groups.map((group) => {
    const off = group.active === false;
    return [
      group.name,
      figure(off ? null : group.cpus, "CPUs", group, off ? "nothing running matches" : group.cpus_note),
      figure(off ? null : group.mem_gib, "GiB", group, off ? "nothing running matches" : ""),
    ];
  });
  const body = rows.length
    ? table(["Group", "CPUs really used", "Memory really used"], rows)
    : el("p", "quiet", "no group is measured on this machine");
  return el("section", "card", el("h3", "", host.host), body);
}

function lists(band, jobs, now, asked) {
  const model = (job) => (job.model ? [job.model] : []);
  const columns = band.id === "gpu" ? ["Job", "Model"] : ["Job"];
  const waiting = band.waiting.map((job) => [
    job.ref,
    ...model(job),
    since(job.ready_since, now),
    asked(job.ask),
  ]);
  const other = band.other.map((job) => [job.ref, ...model(job), job.status]);
  return el(
    "div",
    "hosts",
    listing(
      "Waiting jobs, waiting longest first",
      jobs,
      "none waiting",
      [...columns, "Waiting since", "Asked"],
      waiting,
    ),
    listing("Other jobs", jobs, "none", [...columns, "Status"], other),
  );
}

function gpuBand(band, jobs, now) {
  const asked = (ask) =>
    el(
      "div",
      "",
      ...band.hosts.map((host) => {
        const there = ask[host.host] || {};
        return el(
          "div",
          "",
          `${host.host}: `,
          figure(there.vram_gib, "GiB", host.real, "ask not known there"),
        );
      }),
    );
  return [
    el("div", "hosts", ...band.hosts.map((host) => gpuCard(host, jobs, now))),
    lists(band, jobs, now, asked),
  ];
}

function cpuBand(band, jobs, now) {
  return [
    el("div", "hosts", ...band.hosts.map((host) => cpuCard(host, jobs, now))),
    lists(band, jobs, now, (ask) => askPair(ask, jobs)),
  ];
}

function outsideBand(band) {
  return [el("div", "hosts", ...band.hosts.map(outsideCard))];
}

const BANDS = new Map([
  ["gpu", gpuBand],
  ["cpu", cpuBand],
  ["outside", outsideBand],
]);

function sourceName(name) {
  const [kind, host] = name.split(":");
  if (kind === "state") return "pastore's job list";
  if (kind === "calls") return "front door's call counts";
  if (kind === "models") return `models loaded on ${host}`;
  if (kind === "usage") return `whole machine, ${host}`;
  return name;
}

function sourceState(source) {
  if (source.state === "current") return `current, read ${when(source.read_at)}`;
  return known(source) ? note(0, source) : `not read (${note(null, source)})`;
}

function footer(snapshot, jobs) {
  const runs = snapshot.recent.map((run) => [
    run.ref,
    run.model || "none (CPU job)",
    run.host,
    run.status,
    when(run.started_at),
    run.ended_at ? when(run.ended_at) : "not ended",
  ]);
  const sources = snapshot.sources.map((source) => [sourceName(source.name), sourceState(source)]);
  return el(
    "div",
    "hosts",
    listing(
      "Recent runs",
      jobs,
      "none",
      ["Job", "Model", "Machine", "Result", "Started", "Ended"],
      runs,
    ),
    el("section", "listing", el("h4", "", "Where the figures come from"), table(["Source", "State"], sources)),
  );
}

function jobList(sources) {
  const source = sources.find((one) => one.name === "state") || { state: "unread", reason: "" };
  if (known(source)) return source;
  return { ...source, reason: `job list: ${source.reason || "not measured"}` };
}

/* The server sends a warning as names and numbers; the words are here. A kind it does not know is still shown. */
const WARNINGS = new Map([
  ["scheduler-down", () => "pastore's scheduler is not running: no job starts, and jobs shown as running may have stopped."],
  ["host-unreachable", (w) => `${w.host} does not answer: its figures below are old or missing.`],
  ["source-stale", (w) => `Old figures: ${sourceName(w.name)} was not read again.`],
  ["source-unread", (w) => `No figures: ${sourceName(w.name)} cannot be read.`],
  ["group-stale", (w) => `Old figures: ${w.name} on ${w.host} was not read again.`],
  ["group-unread", (w) => `No figures: ${w.name} on ${w.host} cannot be read.`],
  ["job-over-ask", (w) => `Job ${w.name} on ${w.host} uses ${w.value} ${w.unit}, more than the ${w.limit} it asked for.`],
  ["model-over-ask", (w) => `Model ${w.name} on ${w.host} uses ${w.value} ${w.unit}, more than the ${w.limit} expected of it.`],
  ["job-waiting", (w) => `Job ${[w.name, w.model].filter(Boolean).join(", ")} has waited ${span(w.value)}, more than ${span(w.limit)}.`],
]);

function warningText(warning) {
  const words = WARNINGS.get(warning.kind);
  return words ? words(warning) : `${warning.kind} ${warning.name} ${warning.host}`;
}

function warningStrip(warnings) {
  const items = warnings.map((warning) =>
    el("li", "", ...(warning.new ? [el("strong", "", "New: ")] : []), warningText(warning)),
  );
  const count = warnings.length === 1 ? "1 warning" : `${warnings.length} warnings`;
  return [el("h2", "", count), el("ul", "", ...items)];
}

/* Builds everything before it replaces anything, so a snapshot it cannot draw leaves the last drawing in place. */
function draw(snapshot) {
  if (snapshot.v !== VERSION) throw new Error("the dashboard was updated: reload this page");
  const jobs = jobList(snapshot.sources);
  const bands = snapshot.bands.map((band) =>
    el("section", "band", el("h2", "", band.title), ...BANDS.get(band.id)(band, jobs, snapshot.at)),
  );
  const foot = footer(snapshot, jobs);
  const warnings = snapshot.warnings || [];
  const strip = warningStrip(warnings);
  document.getElementById("bands").replaceChildren(...bands);
  document.getElementById("footer").replaceChildren(foot);
  document.getElementById("warnings").replaceChildren(...strip);
  document.getElementById("warnings").hidden = !warnings.length;
  document.getElementById("sample").hidden = !snapshot.sample;
  showScheduler(snapshot.dispatcher);
  document.getElementById("asof").textContent =
    `Data from ${when(snapshot.at)}, ${warnings.length ? "" : "no warnings, "}view only, refreshed every ${POLL_MS / 1000} seconds.`;
}

function showScheduler(dispatcher) {
  const line = document.getElementById("scheduler");
  const beat = dispatcher.heartbeat ? when(dispatcher.heartbeat) : "never";
  if (dispatcher.up === null) {
    line.textContent = "pastore's scheduler: not known, the job list was not read.";
  } else if (dispatcher.up) {
    const idle = dispatcher.idle ? `idle (${dispatcher.idle})` : "not idle";
    line.textContent = `pastore's scheduler is running, ${idle}; last sign of life ${beat}.`;
  } else {
    line.textContent =
      `pastore's scheduler is NOT running (last sign of life: ${beat}). ` +
      "Jobs shown as running below may have stopped.";
  }
  line.hidden = false;
}

function showProblem(reason) {
  const line = document.getElementById("problem");
  const shownData = lastGood
    ? `Below is the last good data, from ${when(lastGood)}.`
    : "There is no good data yet.";
  line.textContent = reason ? `Cannot refresh: ${reason}. ${shownData}` : "";
  line.hidden = !reason;
}

async function fetchSnapshot() {
  const answer = await fetch("/snapshot.json", { signal: AbortSignal.timeout(FETCH_LIMIT_MS) });
  const body = await answer.json().catch(() => ({}));
  if (!answer.ok) throw new Error(body.error || `the dashboard answered ${answer.status}`);
  return body;
}

async function poll() {
  try {
    const snapshot = await fetchSnapshot();
    draw(snapshot);
    lastGood = snapshot.at;
    showProblem("");
  } catch (error) {
    showProblem(error.message || "unknown reason");
  }
  setTimeout(poll, POLL_MS);
}

poll();
"""

STYLE = """:root {
  color-scheme: light dark;
  --page: #f5f5f5;
  --surface: #ffffff;
  --ink: #191919;
  --ink-soft: #595959;
  --line: #d6d6d6;
  --track: #e6e6e6;
  --ask: #257de0;
  --real: #f47230;
  --machine: #757575;
  --warn: #fbb315;
}
@media (prefers-color-scheme: dark) {
  :root {
    --page: #101010;
    --surface: #191919;
    --ink: #efefef;
    --ink-soft: #b0b0b0;
    --line: #3d3d3d;
    --track: #333333;
    --ask: #338ced;
    --real: #e76624;
    --machine: #9c9c9c;
  }
}
* { box-sizing: border-box; }
[hidden] { display: none; }
body {
  margin: 0 auto;
  padding: 1rem 1.5rem 2rem;
  max-width: 100rem;
  background: var(--page);
  color: var(--ink);
  font: 0.9375rem/1.45 system-ui, sans-serif;
}
h1 { font-size: 1.375rem; margin: 0; }
h2 { font-size: 1.1875rem; margin: 0 0 0.75rem; }
h3 { font-size: 1.0625rem; margin: 0 0 0.25rem; }
h4 { font-size: 0.9375rem; margin: 1rem 0 0.25rem; }
p { margin: 0.25rem 0; }
.band, footer { margin-top: 1.5rem; padding-top: 1rem; border-top: 2px solid var(--line); }
.hosts {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(26rem, 100%), 1fr));
  gap: 0 1rem;
  align-items: start;
}
.card {
  min-width: 0;
  overflow-x: auto;
  height: 100%;
  padding: 0.75rem 1rem 1rem;
  background: var(--surface);
  border: 1px solid var(--line);
  border-radius: 6px;
}
.meter {
  display: grid;
  grid-template-columns: 9rem minmax(5rem, 1fr) 12rem;
  gap: 0.75rem;
  align-items: center;
  margin: 0.375rem 0;
}
@media (max-width: 40rem) {
  .meter { grid-template-columns: 1fr auto; gap: 0.125rem 0.75rem; }
  .meter .bar { grid-column: 1 / -1; grid-row: 2; }
}
.bar { height: 0.625rem; background: var(--track); border-radius: 4px; overflow: hidden; }
.fill { height: 100%; border-radius: 0 4px 4px 0; }
.fill.ask { background: var(--ask); }
.fill.real { background: var(--real); }
.fill.machine { background: var(--machine); }
.figure { font-variant-numeric: tabular-nums; }
.quiet, .note, .doubtful { color: var(--ink-soft); }
.doubtful { font-style: italic; }
table { width: 100%; border-collapse: collapse; }
th, td {
  padding: 0.25rem 0.75rem 0.25rem 0;
  border-bottom: 1px solid var(--line);
  text-align: left;
  vertical-align: top;
  overflow-wrap: anywhere;
}
td { min-width: 5rem; }
td:first-child { min-width: 6.75rem; }
.listing { overflow-x: auto; }
th { color: var(--ink-soft); font-weight: 600; overflow-wrap: normal; }
dl { display: grid; grid-template-columns: max-content 1fr; gap: 0.125rem 1rem; margin: 0; }
dt { color: var(--ink-soft); }
dd { margin: 0; overflow-wrap: anywhere; }
.banner {
  margin: 0.75rem 0 0;
  padding: 0.625rem 1rem;
  background: var(--surface);
  border: 2px solid var(--warn);
  border-radius: 6px;
  font-weight: 700;
}
#notices { position: sticky; top: 0; z-index: 1; max-height: 30vh; overflow-y: auto; background: var(--page); }
#warnings h2 { font-size: 1rem; margin: 0; }
#warnings ul { margin: 0.25rem 0 0; padding-left: 1.25rem; font-weight: 400; overflow-wrap: anywhere; }
.sample { text-align: center; font-size: 1.25rem; }
"""
