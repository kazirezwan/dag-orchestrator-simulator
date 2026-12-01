import { simulate, topoSort } from "./lib/simulator.js";

const $ = (id) => document.getElementById(id);
const NS = "http://www.w3.org/2000/svg";
const el = (tag, attrs, parent) => { const n = document.createElementNS(NS, tag); for (const k in attrs) n.setAttribute(k, attrs[k]); parent?.appendChild(n); return n; };
const fmt = (m) => { const d = Math.floor(m / 1440), h = Math.floor((m % 1440) / 60), mm = Math.round(m % 60); return `day ${d} ${String(h).padStart(2, "0")}:${String(mm).padStart(2, "0")}`; };
const dur = (m) => (m >= 60 ? `${Math.floor(m / 60)}h ${Math.round(m % 60)}m` : `${Math.round(m)}m`);

async function loadExample(name) {
  const dag = await fetch(`examples/${name}`).then((r) => r.json());
  $("dag").value = JSON.stringify(dag, null, 2);
  $("catchup").checked = !!dag.catchup;
  $("mar").value = dag.max_active_runs ?? 16;
  run();
}

function run() {
  let dag;
  try {
    dag = JSON.parse($("dag").value);
    dag.catchup = $("catchup").checked;
    dag.max_active_runs = +$("mar").value || 1;
    topoSort(dag.tasks);
  } catch (e) { $("status").innerHTML = `<span class="err">${e.message}</span>`; return; }
  $("status").textContent = "";
  const r = simulate(dag, { seed: +$("seed").value || 1 });
  const m = r.metrics;
  $("kpis").innerHTML = [
    [`${m.successful_runs}/${m.runs}`, "runs succeeded"],
    [m.backfill_runs, "backfill runs created"],
    [m.retries, "retry attempts"],
    [m.sla_misses, "SLA misses"],
    [dur(m.mean_queue_wait_min), "mean wait for a pool slot"],
    [m.last_run_end_min != null ? fmt(m.last_run_end_min) : "—", "last run finished"],
  ].map(([b, s]) => `<div class="kpi"><b>${b}</b><span>${s}</span></div>`).join("");
  gantt(r, dag);
  runsTable(r);
}

function gantt(r, dag) {
  const order = topoSort(dag.tasks).map((t) => t.id);
  const rows = [];
  for (const run of r.runs) {
    rows.push({ header: run });
    for (const id of order) rows.push({ ti: r.taskInstances.find((x) => x.run_id === run.run_id && x.task_id === id) });
  }
  const times = r.taskInstances.flatMap((x) => x.attempts.flatMap((a) => [a.start_min - a.queued_min, a.end_min])).concat(r.runs.map((x) => x.eligible_min));
  const t0 = Math.min(...times), t1 = Math.max(...times, t0 + 1);
  const W = 1100, rowH = 17, m = { l: 160, r: 10, t: 22 }, H = m.t + rows.length * rowH + 6;
  const X = (t) => m.l + ((t - t0) / (t1 - t0)) * (W - m.l - m.r);
  const host = $("gantt"); host.innerHTML = "";
  const svg = el("svg", { viewBox: `0 0 ${W} ${H}`, role: "img", "aria-label": "Gantt chart of task attempts" }, host);
  const ticks = 6;
  for (let i = 0; i <= ticks; i++) {
    const t = t0 + ((t1 - t0) * i) / ticks;
    el("line", { x1: X(t), x2: X(t), y1: m.t - 4, y2: H, stroke: "var(--line)" }, svg);
    el("text", { x: X(t), y: 12, "text-anchor": "middle", "font-size": 11, fill: "var(--muted)" }, svg).textContent = fmt(t);
  }
  rows.forEach((row, i) => {
    const y = m.t + i * rowH;
    if (row.header) {
      const run = row.header;
      el("rect", { x: 0, y, width: W, height: rowH, fill: "var(--bg)" }, svg);
      el("text", { x: 4, y: y + 12, "font-size": 12, "font-weight": 700, fill: "var(--ink)" }, svg).textContent = `${run.run_id}${run.backfill ? " (backfill)" : ""} · ${run.state}`;
      el("line", { x1: X(run.eligible_min), x2: X(run.eligible_min), y1: y, y2: y + rowH, stroke: "var(--s1)", "stroke-width": 2 }, svg);
      return;
    }
    const x = row.ti;
    el("text", { x: 12, y: y + 11, "font-size": 11.5, fill: "var(--muted)" }, svg).textContent = x.task_id;
    if (!x.attempts.length) {
      if (x.end_min != null) el("rect", { x: X(x.end_min) - 2, y: y + 3, width: 4, height: rowH - 6, fill: "var(--s8)" }, svg).appendChild(title(`${x.task_id}: ${x.state}`));
      return;
    }
    for (const a of x.attempts) {
      if (a.queued_min > 0) el("rect", { x: X(a.start_min - a.queued_min), y: y + 4, width: Math.max(X(a.start_min) - X(a.start_min - a.queued_min), 1), height: rowH - 8, fill: "var(--line)" }, svg);
      const last = a === x.attempts.at(-1);
      const fill = a.outcome === "failed" ? "var(--bad)" : last && x.sla_miss ? "var(--s4)" : "var(--s3)";
      const rect = el("rect", { x: X(a.start_min), y: y + 2, width: Math.max(X(a.end_min) - X(a.start_min), 1.5), height: rowH - 4, rx: 2, fill }, svg);
      rect.appendChild(title(`${x.run_id} · ${x.task_id} · try ${a.try}: ${a.outcome}\n${fmt(a.start_min)} → ${fmt(a.end_min)} (${dur(a.end_min - a.start_min)})\nwaited ${dur(a.queued_min)} for a slot${last && x.sla_miss ? "\nSLA missed" : ""}`));
    }
  });
}
function title(text) { const t = document.createElementNS(NS, "title"); t.textContent = text; return t; }

function runsTable(r) {
  const badge = (s) => `<span class="badge ${s === "success" ? "b-good" : s === "failed" ? "b-bad" : "b-info"}">${s}</span>`;
  const rows = r.runs.map((run) => {
    const tis = r.taskInstances.filter((x) => x.run_id === run.run_id);
    return `<tr><td>${run.run_id}</td><td>${fmt(run.logical_min)}</td><td>${run.backfill ? "backfill" : "scheduled"}</td><td>${fmt(run.eligible_min)}</td><td>${run.start_min != null ? fmt(run.start_min) : "—"}</td><td>${run.end_min != null ? dur(run.end_min - run.start_min) : "—"}</td><td class="num">${tis.reduce((s, x) => s + Math.max(0, x.attempts.length - 1), 0)}</td><td class="num">${tis.filter((x) => x.sla_miss).length}</td><td>${badge(run.state)}</td></tr>`;
  });
  $("runs").innerHTML = `<thead><tr><th>run</th><th>logical date</th><th>type</th><th>eligible</th><th>started</th><th>duration</th><th class="num">retries</th><th class="num">SLA misses</th><th>state</th></tr></thead><tbody>${rows.join("")}</tbody>`;
}

$("run").onclick = run;
$("example").onchange = (e) => loadExample(e.target.value);
for (const id of ["seed", "catchup", "mar"]) $(id).addEventListener("change", run);
loadExample("daily-elt.json");
