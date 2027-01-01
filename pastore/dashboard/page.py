"""The dashboard's page as three constants, HTML, JavaScript and CSS: the script alone draws the snapshot, as text, never as markup.

Depends on: pastore.dashboard.shapes (the sample-data words); the stylesheet names the typeface routes that server.py serves.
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
<h1>pastore</h1>
<div id="machines" role="group" aria-label="Machines to show"></div>
<p id="asof">Loading the first data.</p>
<noscript><p>This page needs JavaScript to draw the data.</p></noscript>
</header>
<p id="sample" class="banner sample" hidden>{SAMPLE_DATA}</p>
<div id="notices" role="region" aria-label="Warnings and refresh problems" tabindex="0" hidden>
<p id="problem" class="banner" role="status" hidden></p>
<section id="warnings" class="banner" role="status" hidden></section>
</div>
<p id="clear" hidden>All clear</p>
<section id="summary" aria-label="At a glance" hidden></section>
<details>
<summary>Details</summary>
<p id="scheduler" hidden></p>
<p id="key">
<span><span class="swatch fill ask"></span>set aside by pastore, from estimates</span>
<span><span class="swatch fill real"></span>really used by pastore's work</span>
<span><span class="swatch fill machine"></span>whole machine, everything on it</span>
<span><span class="swatch fill real over"></span>over the limit</span>
</p>
<main id="bands"></main>
<footer id="footer"></footer>
</details>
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
let lastWarnings = "";
/* The machines whose bars this browser leaves out. A browser that refuses storage forgets them at a reload. */
const HIDDEN = "pastore-hidden-machines";
let hidden = new Set();
try {
  hidden = new Set(JSON.parse(localStorage.getItem(HIDDEN)));
} catch {}

function el(tag, cls, ...kids) {
  const node = document.createElement(tag);
  if (cls) node.className = cls;
  for (const kid of kids) {
    node.append(kid instanceof Node ? kid : document.createTextNode(String(kid)));
  }
  return node;
}

function when(iso, seconds) {
  const at = new Date(iso);
  if (!iso || Number.isNaN(at.getTime())) return "an unknown time";
  const today = at.toDateString() === new Date().toDateString();
  if (today) return at.toLocaleTimeString([], seconds ? {} : { hour: "numeric", minute: "2-digit" });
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

/* An unread value gets a dashed line, not an empty bar, so it never looks like a measured zero. */
function meter(kind, label, raw, limit, unit, stamp, why, extra) {
  const value = shown(raw, stamp);
  const capped = limit !== null && limit !== undefined;
  const bar = el("div", value !== null && capped ? "bar" : "bar unread");
  if (value > 0 && capped) {
    const fill = el("div", value > limit ? `fill ${kind} over` : `fill ${kind}`);
    fill.style.width = `${Math.min(100, (100 * value) / limit)}%`;
    bar.append(fill);
  }
  const text = tagged(value, capped ? `${value} of ${limit} ${unit}` : `${value} ${unit}`, stamp, why);
  if (value !== null && capped && value > limit) text.append(el("strong", "", " over the limit"));
  const more = extra && value !== null ? [el("span", "note more", extra)] : [];
  return el("div", "meter", el("span", "label", label), bar, text, ...more);
}

function part(tag, role, ...kids) {
  const node = el(tag, "", ...kids);
  node.role = role;
  return node;
}

/* Each cell carries its column's heading, which a narrow screen shows beside it in place of the heading row.
   The roles are said outright because that restyling can cost a table its meaning to a screen reader. */
function table(headings, rows) {
  const head = part("tr", "row", ...headings.map((heading) => part("th", "columnheader", heading)));
  const body = rows.map((cells) =>
    part(
      "tr",
      "row",
      ...cells.map((cell, column) => {
        const node = part("td", "cell", cell);
        node.dataset.label = headings[column];
        return node;
      }),
    ),
  );
  return part("table", "table", part("thead", "rowgroup", head), part("tbody", "rowgroup", ...body));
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

function frontDoor(calls, host) {
  const queued = Object.entries(calls.queued || {}).filter(([, count]) => count > 0);
  const names = queued.map(([level, count]) => `${LEVELS.get(level) || level} ${count}`);
  const pairs = [];
  if (known(calls)) {
    pairs.push(["Can run at once", figure(calls.slots, "", calls)]);
    pairs.push(["Running now", figure(calls.in_flight, "", calls)]);
    pairs.push(["Free places", figure(calls.free, "", calls)]);
    pairs.push(["Waiting", tagged(0, names.join(", ") || "none", calls)]);
    if (names.length) pairs.push(["Longest wait", figure(calls.oldest_wait_s, "seconds", calls)]);
  } else {
    pairs.push(["Places and waiting", figure(null, "", calls)]);
  }
  const title = `Model requests at ${host}'s front door (not the job queue)`;
  return el("section", "listing", el("h4", "", title), facts(pairs));
}

/* What the loaded models were estimated at, when pastore now counts something else; empty otherwise or when not known. */
function estimated(host) {
  const parts = host.models.map((model) => model.estimate_gib);
  if (!known(host.real) || !parts.length || parts.some((one) => typeof one !== "number")) return "";
  const sum = Math.round(10 * parts.reduce((a, b) => a + b, 0)) / 10;
  return sum !== host.ask.vram_gib ? `estimated before loading: ${sum} GiB` : "";
}

function cardLine(host) {
  const { capacity, machine } = host;
  const total = shown(machine.vram_total_gib, machine);
  const most = capacity.max_models === 1 ? "1 model" : `${capacity.max_models} models`;
  const size = total === null ? "Graphics memory" : `Graphics memory: ${total} GiB on the card,`;
  return `${size} pastore may use ${capacity.vram_gib} GiB. At most ${most} loaded at a time.`;
}

function gpuCard(host, jobs, now) {
  const { capacity, real, machine } = host;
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
    el("p", "", cardLine(host)),
    meter("ask", "Set aside by pastore", host.ask.vram_gib, limit, "GiB", asked, "one model's estimate is not known", estimated(host)),
    meter("real", "Really used by loaded models", real.vram_gib, limit, "GiB", real),
    meter("machine", "Whole card, everything on it", machine.vram_used_gib, machine.vram_total_gib, "GiB", machine),
    frontDoor(host.calls, host.host),
    listing(
      `Models loaded on ${host.host}`,
      real,
      "none loaded",
      ["Model", "Estimated before loading", "Set aside by pastore", "Really used"],
      models,
    ),
    listing(
      `Model jobs running on ${host.host}`,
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
  const why = "what it asked is not known";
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
  const why = "what one job asks for is not known";
  return [
    el("p", "", `pastore's share: ${capacity.cpus} CPUs and ${capacity.mem_gib} GiB of memory`),
    meter("ask", "CPUs set aside", ask.cpus, capacity.cpus, "CPUs", jobs, why),
    meter("real", "CPUs really used", real.cpus, capacity.cpus, "CPUs", used, waitsFor),
    meter("ask", "Memory set aside", ask.mem_gib, capacity.mem_gib, "GiB", jobs, why),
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
    el("h4", "", `All of ${host.host}: everything on it, not only pastore`),
    meter("machine", "CPUs busy", machine.cpus, machine.cpu_count, "CPUs", machine, machine.cpus_note),
    meter("machine", "Memory in use", machine.mem_used_gib, machine.mem_total_gib, "GiB", machine),
    listing(
      `CPU jobs running on ${host.host}`,
      jobs,
      "none running",
      ["Job", "Running since", "Set aside", "Really used"],
      running,
    ),
  );
}

function outsideCard(host) {
  const rows = host.groups.map((group) => {
    const off = group.active === false;
    return [
      group.name,
      figure(off ? null : group.cpus, "CPUs", group, off ? "not running now" : group.cpus_note),
      figure(off ? null : group.mem_gib, "GiB", group, off ? "not running now" : ""),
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
      [...columns, "Waiting since", "Asks for"],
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
          figure(there.vram_gib, "GiB", host.real, "estimate not known for this machine"),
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
    el(
      "section",
      "listing",
      el("h4", "", "Where the figures come from"),
      table(["Source", "State"], sources),
      el("p", "quiet", "Single calls to a model, outside any job, are not reported by the front door."),
    ),
  );
}

function jobList(sources) {
  const source = sources.find((one) => one.name === "state") || { state: "unread", reason: "" };
  if (known(source)) return source;
  return { ...source, reason: `job list: ${source.reason || "not measured"}` };
}

/* The server sends a warning as names and numbers; the words are here. A kind it does not know is still shown. */
const WARNINGS = new Map([
  ["scheduler-down", () => "Scheduler stopped: no job starts."],
  ["host-unreachable", (w) => `${w.host} does not answer.`],
  ["source-stale", (w) => `Old figures: ${sourceName(w.name)}.`],
  ["source-unread", (w) => `No figures: ${sourceName(w.name)}.`],
  ["group-stale", (w) => `Old figures: ${w.name} on ${w.host}.`],
  ["group-unread", (w) => `No figures: ${w.name} on ${w.host}.`],
  ["job-over-ask", (w) => `${w.name}: uses ${w.value} ${w.unit}, asked for ${w.limit}.`],
  ["model-over-ask", (w) => `${w.name}: uses ${w.value} ${w.unit}, expected ${w.limit}.`],
  ["job-waiting", (w) => `${[w.name, w.model].filter(Boolean).join(", ")}: waiting ${span(w.value)}.`],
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
  return [el("h2", "", count, el("span", "cue", "")), el("ul", "", ...items)];
}

/* The box leaves the page while it is empty, and says so while it holds more than it shows. */
function tidyNotices() {
  const box = document.getElementById("notices");
  box.hidden = document.getElementById("problem").hidden && document.getElementById("warnings").hidden;
  const cue = box.querySelector(".cue");
  document.getElementById("clear").hidden = !lastGood || !box.hidden;
  const more = !box.hidden && box.scrollHeight > box.clientHeight + 1;
  const words = more ? ": scroll this box to read them all" : "";
  if (cue && cue.textContent !== words) cue.textContent = words;
}

/* One resource of one machine: how full it is, and in the bar which part of that is pastore's work. */
function gauge(name, ours, used, total, unit, stamp, words) {
  const seen = total ? shown(used, stamp) : null;
  const row = (figure, bar, small) =>
    el("div", "gauge", el("span", "label", name), el("b", "", figure), bar, el("span", "note", small));
  if (seen === null) return row(DASH, el("div", "bar unread"), note(null, stamp, words));
  const width = (value) => `${Math.min(100, (100 * value) / total)}%`;
  const part = Math.min(ours || 0, seen);
  const bar = el("div", "bar");
  for (const [kind, value] of [["real", part], ["rest", seen - part]]) {
    if (value <= 0) continue;
    const fill = el("div", `fill ${kind}`);
    fill.style.width = width(value);
    bar.append(fill);
  }
  const small = [`${seen} of ${total} ${unit}`, words, ours === null ? "pastore's part not read" : "", note(0, stamp)];
  return row(`${Math.round((100 * seen) / total)}%`, bar, small.filter(Boolean).join(", "));
}

function gpuGauge(gpu) {
  const { machine, real, capacity } = gpu;
  const models = shown(real.vram_gib, real);
  if (models !== null && shown(machine.vram_used_gib, machine) === null) {
    return gauge("GPU", models, models, capacity.vram_gib, "GiB", real, "models only");
  }
  return gauge("GPU", models, machine.vram_used_gib, machine.vram_total_gib, "GiB", machine);
}

function panel(gpu, cpu, jobs) {
  const { machine } = cpu;
  const used = combine(jobs, ...cpu.running.map((run) => run.real));
  return el(
    "section",
    "panel",
    el("h2", "", cpu.host),
    gpuGauge(gpu),
    gauge("CPU", shown(cpu.real.cpus, used), machine.cpus, machine.cpu_count, "CPUs", machine, machine.cpus_note),
    gauge("Memory", shown(cpu.real.mem_gib, used), machine.mem_used_gib, machine.mem_total_gib, "GiB", machine),
  );
}

/* What a job asks for, in a few characters. A waiting model job asks per machine: the first known one is shown. */
function askWords(ask) {
  if ("cpus" in ask) return ask.cpus === null ? "" : `${ask.cpus} CPU, ${ask.mem_gib} GiB`;
  const sizes = "vram_gib" in ask ? [ask.vram_gib] : Object.values(ask).map((there) => there.vram_gib);
  const size = sizes.find((one) => typeof one === "number");
  return size === undefined ? "" : `${size} GiB GPU`;
}

function tally(count, words, items) {
  const rows = items.slice(0, 4).map(([name, ...facts]) =>
    el("li", "", el("strong", "", name), el("span", "note", facts.filter(Boolean).join(" \u00b7 "))),
  );
  if (items.length > 4) rows.push(el("li", "note", `and ${items.length - 4} more`));
  return el("section", "tally", el("h2", "", el("b", "", count), ` ${words}`), el("ul", "", ...rows));
}

/* The first screen: how full each machine is, and the jobs. A count that was not read is a dash, never a zero. */
function glance(snapshot, jobs) {
  const find = (id) => snapshot.bands.find((band) => band.id === id);
  const [gpu, cpu] = [find("gpu"), find("cpu")];
  const all = (pick) => [gpu, cpu].flatMap(pick);
  const count = (list) => (known(jobs) ? list.length : DASH);
  const age = (iso) => span(Math.max(0, Math.floor((new Date(snapshot.at) - new Date(iso)) / 60000)));
  const running = all((band) => band.hosts.flatMap((host) => host.running));
  const waiting = all((band) => band.waiting).sort((a, b) => new Date(a.ready_since) - new Date(b.ready_since));
  const stuck = all((band) => band.other).filter((job) => job.status === "blocked" || job.status === "failed");
  const calls = gpu.hosts.flatMap(({ calls }) => (calls && known(calls) ? Object.entries(calls.queued || {}) : []));
  const queued = calls.filter(([, number]) => number > 0);
  const tallies = [
    tally(count(running), "running", running.map((run) => [run.ref, run.model, askWords(run.ask), run.host])),
    tally(count(waiting), "waiting", waiting.map((job) => [job.ref, job.model, askWords(job.ask), age(job.ready_since)])),
  ];
  if (stuck.length) tallies.push(tally(stuck.length, "stuck", stuck.map((job) => [job.ref, job.model, job.status])));
  if (queued.length) {
    const total = queued.reduce((sum, [, number]) => sum + number, 0);
    tallies.push(tally(total, "model calls waiting", queued.map(([level, number]) => [LEVELS.get(level) || level, `${number}`])));
  }
  const panels = cpu.hosts.map((host) => {
    const box = panel(gpu.hosts.find((one) => one.host === host.host), host, jobs);
    box.dataset.host = host.host;
    return box;
  });
  const swatch = (kind, words) => el("span", "", el("span", `swatch fill ${kind}`), words);
  return [
    el("div", "hosts", ...panels),
    el("p", "legend", swatch("real", "pastore's work"), swatch("rest", "everything else")),
    el("div", "tallies", ...tallies),
  ];
}

function hidePanels() {
  for (const one of document.querySelectorAll(".panel")) one.hidden = hidden.has(one.dataset.host);
}

/* One tick box per machine, kept between refreshes so that the keyboard's place is not lost. */
function machineToggles(names) {
  const box = document.getElementById("machines");
  if (box.textContent === names.join("")) return;
  const toggle = (name) => {
    const tick = el("input", "");
    tick.type = "checkbox";
    tick.checked = !hidden.has(name);
    tick.addEventListener("change", () => {
      if (tick.checked) hidden.delete(name);
      else hidden.add(name);
      try {
        localStorage.setItem(HIDDEN, JSON.stringify([...hidden]));
      } catch {}
      hidePanels();
    });
    return el("label", "", tick, name);
  };
  box.replaceChildren(...names.map(toggle));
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
  const first = glance(snapshot, jobs);
  document.getElementById("bands").replaceChildren(...bands);
  document.getElementById("footer").replaceChildren(foot);
  const said = JSON.stringify(warnings);
  if (said !== lastWarnings) {
    lastWarnings = said;
    document.getElementById("warnings").replaceChildren(...strip);
    document.getElementById("warnings").hidden = !warnings.length;
  }
  tidyNotices();
  document.getElementById("summary").replaceChildren(...first);
  machineToggles([...document.querySelectorAll(".panel")].map((one) => one.dataset.host));
  hidePanels();
  document.getElementById("summary").hidden = false;
  document.getElementById("sample").hidden = !snapshot.sample;
  showScheduler(snapshot.dispatcher);
  document.getElementById("asof").textContent =
    `Updated ${when(snapshot.at, true)}`;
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
  const minutes = lastGood ? Math.max(0, Math.floor((Date.now() - new Date(lastGood)) / 60000)) : 0;
  const shownData = lastGood
    ? `Below is the last good data, from ${when(lastGood)} (${span(minutes)} ago).`
    : "There is no good data yet.";
  const words = reason ? `Cannot refresh: ${reason}. ${shownData}` : "";
  if (line.textContent !== words) line.textContent = words;
  line.hidden = !reason;
  tidyNotices();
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

window.addEventListener("resize", tidyNotices);
poll();
"""

STYLE = """@font-face {
  font-family: "Libre Franklin";
  font-weight: 400;
  font-display: swap;
  src: url(/fonts/LibreFranklin-Regular.woff) format("woff");
}
@font-face {
  font-family: "Libre Franklin";
  font-weight: 600;
  font-display: swap;
  src: url(/fonts/LibreFranklin-SemiBold.woff) format("woff");
}
@font-face {
  font-family: "DM Serif Display";
  font-weight: 400;
  font-display: swap;
  src: url(/fonts/DMSerifDisplay-Regular.woff) format("woff");
}
@font-face {
  font-family: "DM Serif Display";
  font-style: italic;
  font-weight: 400;
  font-display: swap;
  src: url(/fonts/DMSerifDisplay-Italic.woff) format("woff");
}
:root {
  color-scheme: light dark;
  --bg: #fafaf8;
  --text: #1c1c1c;
  --muted: #5a5a5a;
  --line: #dcdcd5;
  --track: #e6e6e1;
  --forest: #456b51;
  --accent: #c8a96e;
  --red: #a8321f;
  --machine: #72726d;
  --rest: #b4b4ab;
  --serif: "DM Serif Display", Georgia, serif;
}
@media (prefers-color-scheme: dark) {
  :root {
    --bg: #171917;
    --text: #e9e8e3;
    --muted: #a5a59e;
    --line: #31342f;
    --track: #2a2d29;
    --forest: #8fb89d;
    --red: #ff8a78;
    --machine: #969992;
    --rest: #5b5f57;
  }
}
* { box-sizing: border-box; }
[hidden] { display: none !important; }
body {
  margin: 0;
  padding: 0 2.5rem 3.5rem;
  background: var(--bg);
  color: var(--text);
  font: 0.9375rem/1.5 "Libre Franklin", "Franklin Gothic Book", Arial, sans-serif;
}
b, strong, h1, h3, th { font-weight: 600; }
p { margin: 0.25rem 0; }
h4, th, dt, td::before {
  font-size: 0.71875rem;
  font-weight: 600;
  letter-spacing: 0.11em;
  text-transform: uppercase;
  color: var(--muted);
}
header {
  display: flex;
  flex-wrap: wrap;
  align-items: baseline;
  gap: 0.25rem 1rem;
  padding: 1.125rem 0;
  border-bottom: 1px solid var(--line);
}
h1 { font-size: 1.25rem; margin: 0; }
.sample, #clear { font-family: var(--serif); font-style: italic; font-weight: 400; color: var(--forest); }
#asof { margin: 0 0 0 auto; font-size: 0.8125rem; color: var(--muted); }
#machines { display: flex; flex-wrap: wrap; gap: 0.25rem 1rem; margin-left: 1rem; }
#machines label { cursor: pointer; }
#machines input { margin: 0 0.375rem 0 0; accent-color: var(--forest); }
#clear { margin: 1rem 0 0; font-size: 2rem; line-height: 1.2; }
#summary > .hosts { margin-top: 1rem; }
.gauge {
  display: grid;
  grid-template-columns: 5.5rem minmax(0, 1fr) 5.5rem;
  gap: 0 1rem;
  align-items: center;
  margin: 0.75rem 0;
}
.gauge .label { font-size: 1.125rem; font-weight: 600; }
.gauge b { grid-column: 3; text-align: right; font: 400 2.25rem/1 var(--serif); font-variant-numeric: tabular-nums; }
.gauge .bar { grid-column: 2; grid-row: 1; display: flex; gap: 2px; height: 1.5rem; }
.gauge .bar.unread { height: 0; }
.gauge .note { grid-column: 2 / -1; }
.legend { display: flex; gap: 0.25rem 1.75rem; margin: 0.25rem 0 0; font-size: 0.8125rem; color: var(--muted); }
.tallies {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(13rem, 100%), 1fr));
  gap: 1rem 2.75rem;
  margin-top: 1.25rem;
  padding-top: 1rem;
  border-top: 2px solid var(--text);
}
.tally h2 { margin: 0 0 0.25rem; font-size: 1.375rem; }
.tally b { font-weight: 400; font-size: 2.25rem; font-variant-numeric: tabular-nums; }
.tally ul { list-style: none; margin: 0; padding: 0; }
.tally li { margin: 0.375rem 0; overflow-wrap: anywhere; }
.tally li .note { display: block; }
details { margin-top: 1.5rem; border-top: 1px solid var(--line); }
summary { padding: 0.75rem 0; color: var(--muted); font-weight: 600; cursor: pointer; }
#scheduler, #key { margin: 0.625rem 0 0; font-size: 0.8125rem; color: var(--muted); }
#key { display: flex; flex-wrap: wrap; gap: 0.25rem 1.75rem; }
.swatch { display: inline-block; width: 1.5rem; height: 0.625rem; margin-right: 0.5rem; }
.band, footer { margin-top: 2.25rem; padding-top: 0.75rem; border-top: 2px solid var(--text); }
h2 { font: 400 1.625rem/1.2 var(--serif); margin: 0 0 0.75rem; }
h3 { font-size: 1.125rem; margin: 0 0 0.5rem; padding-bottom: 0.375rem; border-bottom: 1px solid var(--line); }
h4 { margin: 1.25rem 0 0.125rem; }
.hosts {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(min(26rem, 100%), 1fr));
  gap: 0 2.75rem;
  align-items: start;
}
.card { min-width: 0; overflow-x: auto; padding-bottom: 1.5rem; }
.meter {
  display: grid;
  grid-template-columns: minmax(0, 13rem) minmax(5rem, 1fr) minmax(0, 11.5rem);
  gap: 0 0.75rem;
  align-items: center;
  margin: 0.5rem 0;
}
.meter .more { grid-column: 3; }
@media (max-width: 40rem) {
  body { padding: 0 1.125rem 2.5rem; }
  header { padding: 0.875rem 0; }
  .gauge { grid-template-columns: 4.5rem minmax(0, 1fr) 4.5rem; gap: 0 0.5rem; margin: 0.5rem 0; }
  #asof { margin-left: 0; }
  .meter { grid-template-columns: 1fr auto; gap: 0.125rem 0.75rem; }
  .meter .bar { grid-column: 1 / -1; grid-row: 2; }
  .meter .more { grid-column: 1 / -1; grid-row: 3; }
}
.bar { height: 0.625rem; background: var(--track); border-radius: 2px; overflow: hidden; }
.bar.unread { height: 0; background: none; border-top: 1px dashed var(--muted); }
.fill { --ink: var(--forest); height: 100%; border-radius: 0 2px 2px 0; background: var(--ink); }
.swatch.fill { height: 0.75rem; vertical-align: -0.0625rem; }
.fill.machine { --ink: var(--machine); }
.fill.rest { --ink: var(--rest); }
.fill.over { --ink: var(--red); }
.fill.ask {
  background: repeating-linear-gradient(135deg, var(--ink) 0 2px, transparent 2px 6px);
  border-right: 2px solid var(--ink);
}
.meter strong { color: var(--red); }
.figure, td { font-variant-numeric: tabular-nums; }
.quiet, .note, .doubtful { color: var(--muted); }
.note { font-size: 0.8125rem; }
.doubtful { font-style: italic; }
table { width: 100%; border-collapse: collapse; }
th, td {
  padding: 0.375rem 0.875rem 0.375rem 0;
  border-bottom: 1px solid var(--line);
  text-align: left;
  vertical-align: top;
  overflow-wrap: break-word;
}
td { min-width: 5rem; }
td:first-child { min-width: 6.75rem; }
.listing { overflow-x: auto; }
th { border-bottom-color: var(--text); overflow-wrap: normal; }
dl { display: grid; grid-template-columns: max-content 1fr; gap: 0.125rem 1rem; align-items: baseline; margin: 0; }
dd { margin: 0; overflow-wrap: anywhere; }
.banner {
  margin: 0.875rem 0 0;
  padding: 0.125rem 0 0.125rem 1rem;
  border-left: 4px solid var(--accent);
  font-weight: 600;
}
#problem { border-left-color: var(--red); color: var(--red); }
#notices { position: sticky; top: 0; z-index: 1; max-height: 30vh; overflow-y: auto; background: var(--bg); }
#notices:focus-visible { outline: 2px solid var(--forest); outline-offset: -2px; }
#warnings { box-shadow: 0 1px 0 var(--line); }
#warnings h2 { margin: 0; color: var(--red); }
#warnings ul { list-style: none; margin: 0.125rem 0 0; padding: 0; font-weight: 400; overflow-wrap: anywhere; }
#warnings li { margin: 0.125rem 0; }
.sample { font-size: 1.25rem; }
@media (max-width: 40rem) {
  thead { position: absolute; width: 1px; height: 1px; overflow: hidden; clip-path: inset(50%); }
  tr { display: block; padding: 0.375rem 0; border-bottom: 1px solid var(--line); }
  td { display: grid; grid-template-columns: 9.5rem minmax(0, 1fr); gap: 0 0.75rem; align-items: baseline; padding: 0.0625rem 0; border: 0; }
  td::before { content: attr(data-label); }
}
"""
