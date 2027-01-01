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
<h1>pastore <em>slots, what was asked, what is really used</em></h1>
<p id="asof">Loading the first data.</p>
<noscript><p>This page needs JavaScript to draw the data.</p></noscript>
</header>
<p id="sample" class="banner sample" hidden>{SAMPLE_DATA}</p>
<div id="notices" role="region" aria-label="Warnings and refresh problems" tabindex="0" hidden>
<p id="problem" class="banner" role="status" hidden></p>
<section id="warnings" class="banner" role="status" hidden></section>
</div>
<section id="summary" aria-label="At a glance" hidden></section>
<p id="scheduler" hidden></p>
<p id="key">
<span><span class="swatch fill ask"></span>set aside by pastore, from estimates</span>
<span><span class="swatch fill real"></span>really used by pastore's work</span>
<span><span class="swatch fill machine"></span>whole machine, everything on it</span>
<span><span class="swatch fill real over"></span>over the limit</span>
</p>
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
let lastWarnings = "";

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
  return [el("h2", "", count, el("span", "cue", "")), el("ul", "", ...items)];
}

/* The box leaves the page while it is empty, and says so while it holds more than it shows. */
function tidyNotices() {
  const box = document.getElementById("notices");
  box.hidden = document.getElementById("problem").hidden && document.getElementById("warnings").hidden;
  const cue = box.querySelector(".cue");
  const more = !box.hidden && box.scrollHeight > box.clientHeight + 1;
  const words = more ? ": scroll this box to read them all" : "";
  if (cue && cue.textContent !== words) cue.textContent = words;
}

function stat(label, value, words) {
  const extra = words ? [el("span", "note", `(${words})`)] : [];
  return el("div", "stat", el("b", "", value), el("span", "label", label), ...extra);
}

function line(label, words) {
  return el("p", "line", el("span", "label", label), words);
}

function named(label, jobs) {
  const names = jobs.slice(0, 3).map((job) => (job.model ? `${job.ref} (${job.model})` : job.ref));
  if (jobs.length > 3) names.push(`and ${jobs.length - 3} more`);
  return line(label, names.join(", "));
}

function share(name, used, total, why) {
  if (typeof used === "number" && total) return `${name} ${Math.round((100 * used) / total)}%`;
  return `${name} ${DASH} (${why || "not measured"})`;
}

function machineLine(host) {
  const { machine } = host;
  const why = note(known(machine) ? 0 : null, machine);
  const words = known(machine)
    ? [
        share("graphics memory", machine.vram_used_gib, machine.vram_total_gib),
        share("CPUs", machine.cpus, machine.cpu_count, machine.cpus_note),
        share("memory", machine.mem_used_gib, machine.mem_total_gib),
      ].join(", ") + " in use"
    : DASH;
  return line(`All of ${host.host}`, why ? `${words} (${why})` : words);
}

function setAside(name, asked, used, unit, askStamp, useStamp) {
  const words = (value, stamp) => {
    const seen = shown(value, stamp);
    return seen === null || seen === undefined ? DASH : `${seen}${unit}`;
  };
  return `${name} ${words(asked, askStamp)} set aside, ${words(used, useStamp)} used`;
}

/* pastore's own share of one machine, with the same sources as the bars below; a dash there is explained in its band. */
function pastoreLine(name, gpu, cpu, jobs) {
  const parts = [];
  if (gpu) {
    const asked = combine(gpu.real, jobs);
    parts.push(setAside("graphics memory", gpu.ask.vram_gib, gpu.real.vram_gib, " GiB", asked, gpu.real));
  }
  if (cpu && (cpu.capacity.cpus || cpu.capacity.mem_gib || cpu.running.length)) {
    const used = combine(jobs, ...cpu.running.map((run) => run.real));
    parts.push(setAside("CPUs", cpu.ask.cpus, cpu.real.cpus, "", jobs, used));
    parts.push(setAside("memory", cpu.ask.mem_gib, cpu.real.mem_gib, " GiB", jobs, used));
  } else if (cpu) {
    parts.push("no CPU or memory share");
  }
  const words = parts.join("; ");
  return line(`pastore on ${name}`, words.includes(DASH) ? `${words} (${DASH}: not read, see its band below)` : words);
}

/* One total only when every front door was read; else a dash, with each machine's own count in words. */
function requestsStat(hosts) {
  const doors = hosts.filter((host) => host.calls);
  const count = (host) => Object.values(host.calls.queued || {}).reduce((a, b) => a + b, 0);
  const label = "Model requests waiting";
  if (!doors.length) return stat(label, DASH, "no front door");
  if (doors.every((host) => known(host.calls))) {
    const total = doors.reduce((sum, host) => sum + count(host), 0);
    return stat(label, total, note(0, combine(...doors.map((host) => host.calls))));
  }
  const each = doors.map((host) => {
    if (!known(host.calls)) return `${host.host}: not read, ${note(null, host.calls)}`;
    const old = note(0, host.calls);
    return `${host.host}: ${count(host)}${old ? `, ${old}` : ""}`;
  });
  return stat(label, DASH, each.join("; "));
}

/* The few things to read first. A count from an unread source is a dash with the reason, never a zero. */
function summary(snapshot, jobs, warnings) {
  const hosts = snapshot.bands.flatMap((band) => band.hosts);
  const waiting = snapshot.bands
    .flatMap((band) => band.waiting || [])
    .sort((a, b) => new Date(a.ready_since) - new Date(b.ready_since));
  const running = hosts.flatMap((host) => host.running || []);
  const other = snapshot.bands.flatMap((band) => band.other || []);
  const count = (number) => (known(jobs) ? number : DASH);
  const why = note(known(jobs) ? 0 : null, jobs);
  const jobsWord = (number, word) => `${number === 1 && known(jobs) ? "Job" : "Jobs"} ${word}`;
  const stats = [
    stat(jobsWord(running.length, "running"), count(running.length), why),
    stat(jobsWord(waiting.length, "waiting"), count(waiting.length), why),
  ];
  const lines = [];
  if (known(jobs)) {
    for (const status of ["blocked", "failed"]) {
      const stuck = other.filter((job) => job.status === status);
      if (stuck.length) stats.push(stat(jobsWord(stuck.length, status), stuck.length, why));
      if (stuck.length) lines.push(named(`${status[0].toUpperCase()}${status.slice(1)}`, stuck));
    }
    if (running.length) lines.unshift(named("Running", running));
    if (waiting.length) lines.push(named("Waiting longest", waiting));
    const minutes = waiting.length ? Math.floor((new Date(snapshot.at) - new Date(waiting[0].ready_since)) / 60000) : -1;
    if (minutes >= 0) stats.push(stat("Longest job wait", span(minutes), why));
  }
  stats.push(requestsStat(snapshot.bands.flatMap((band) => (band.id === "gpu" ? band.hosts : []))));
  if (!warnings.length) stats.push(stat("Warnings", 0));
  const hostsOf = (id) => (snapshot.bands.find((band) => band.id === id) || { hosts: [] }).hosts;
  const machines = (snapshot.bands.find((band) => band.hosts.some((host) => host.machine)) || { hosts: [] }).hosts;
  for (const host of machines) {
    const same = (one) => one.host === host.host;
    lines.push(pastoreLine(host.host, hostsOf("gpu").find(same), hostsOf("cpu").find(same), jobs), machineLine(host));
  }
  return [el("div", "stats", ...stats), ...lines];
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
  const stats = summary(snapshot, jobs, warnings);
  document.getElementById("bands").replaceChildren(...bands);
  document.getElementById("footer").replaceChildren(foot);
  const said = JSON.stringify(warnings);
  if (said !== lastWarnings) {
    lastWarnings = said;
    document.getElementById("warnings").replaceChildren(...strip);
    document.getElementById("warnings").hidden = !warnings.length;
  }
  tidyNotices();
  document.getElementById("summary").replaceChildren(...stats);
  document.getElementById("summary").hidden = false;
  document.getElementById("sample").hidden = !snapshot.sample;
  showScheduler(snapshot.dispatcher);
  document.getElementById("asof").textContent =
    `Data from ${when(snapshot.at, true)}, ${warnings.length ? "" : "no warnings, "}view only, refreshed every ${POLL_MS / 1000} seconds.`;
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
  }
}
* { box-sizing: border-box; }
[hidden] { display: none !important; }
body {
  margin: 0 auto;
  padding: 0 2.5rem 3.5rem;
  max-width: 100rem;
  background: var(--bg);
  color: var(--text);
  font: 0.9375rem/1.5 "Libre Franklin", "Franklin Gothic Book", Arial, sans-serif;
}
b, strong, h1, h3, th { font-weight: 600; }
p { margin: 0.25rem 0; }
h4, th, dt, td::before, .stat .label, .line .label, #warnings h2 {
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
h1 em, .sample { font-family: var(--serif); font-style: italic; font-weight: 400; color: var(--forest); }
#asof { margin: 0 0 0 auto; font-size: 0.8125rem; color: var(--muted); }
#summary { margin-top: 1.5rem; padding: 0.625rem 0; border-top: 2px solid var(--text); border-bottom: 1px solid var(--line); }
.stats { display: flex; flex-wrap: wrap; align-items: baseline; gap: 0.375rem 2.5rem; margin-bottom: 0.375rem; }
.line { margin: 0.125rem 0; overflow-wrap: anywhere; }
.line .label { display: inline-block; min-width: 13.5rem; margin-right: 0.75rem; }
.stat { display: inline-flex; flex-wrap: wrap; align-items: baseline; gap: 0 0.5rem; }
.stat b { font: 400 1.75rem/1.1 var(--serif); font-variant-numeric: tabular-nums; }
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
  .line .label { display: block; }
  #asof { margin-left: 0; }
  .meter { grid-template-columns: 1fr auto; gap: 0.125rem 0.75rem; }
  .meter .bar { grid-column: 1 / -1; grid-row: 2; }
  .meter .more { grid-column: 1 / -1; grid-row: 3; }
}
.bar { height: 0.625rem; background: var(--track); border-radius: 2px; overflow: hidden; }
.bar.unread { height: 0; background: none; border-top: 1px dashed var(--muted); }
.fill { --ink: var(--forest); height: 100%; border-radius: 0 2px 2px 0; background: var(--ink); }
.fill.machine { --ink: var(--machine); }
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
#warnings h2 { margin: 0; font-family: inherit; line-height: 1.5; }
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
