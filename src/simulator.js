// Discrete-event simulator of a workflow orchestrator (Airflow-like semantics), in minutes.
// Pure ES module, no dependencies: used by the browser UI and by `node --test`.

export function mulberry32(seed) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const TERMINAL = new Set(["success", "failed", "upstream_failed", "skipped"]);
const DEFAULTS = { upstream: [], duration_min: 10, jitter: 0.2, fail_prob: 0, retries: 0, retry_delay_min: 5, backoff: 2, max_retry_delay_min: 60, trigger_rule: "all_success", sla_min: null, pool: "default" };

/** Validate a DAG and return tasks in topological order. Throws on unknown upstream or cycles. */
export function topoSort(tasks) {
  const ids = new Set(tasks.map((t) => t.id));
  if (ids.size !== tasks.length) throw new Error("duplicate task ids");
  for (const t of tasks) for (const u of t.upstream || []) if (!ids.has(u)) throw new Error(`task "${t.id}" depends on unknown task "${u}"`);
  const indeg = new Map(tasks.map((t) => [t.id, (t.upstream || []).length]));
  const down = new Map(tasks.map((t) => [t.id, []]));
  for (const t of tasks) for (const u of t.upstream || []) down.get(u).push(t.id);
  const queue = tasks.filter((t) => indeg.get(t.id) === 0).map((t) => t.id), order = [];
  while (queue.length) {
    const id = queue.shift(); order.push(id);
    for (const d of down.get(id)) { indeg.set(d, indeg.get(d) - 1); if (indeg.get(d) === 0) queue.push(d); }
  }
  if (order.length !== tasks.length) {
    const stuck = tasks.filter((t) => !order.includes(t.id)).map((t) => t.id);
    throw new Error(`cycle detected among: ${stuck.join(", ")}`);
  }
  const byId = new Map(tasks.map((t) => [t.id, t]));
  return order.map((id) => byId.get(id));
}

/** Delay before retry number `attempt` (1-based): exponential backoff, capped, with ±10% jitter. */
export function retryDelay(task, attempt, rnd = () => 0.5) {
  const base = task.retry_delay_min * Math.pow(task.backoff, attempt - 1);
  return Math.round(Math.min(base, task.max_retry_delay_min) * (0.9 + 0.2 * rnd()));
}

/**
 * Simulate a DAG.
 * dag = { interval_min, start_min, deploy_min, horizon_min, catchup, max_active_runs, pools:{name:slots}, tasks:[...] }
 * Runs: one per schedule interval; the run for [start, start+interval) becomes eligible at start+interval.
 * catchup=true backfills every missed interval at deploy time; catchup=false only the latest one.
 */
export function simulate(dag, { seed = 1 } = {}) {
  const rnd = mulberry32(seed);
  const tasks = topoSort(dag.tasks.map((t) => ({ ...DEFAULTS, ...t })));
  const interval = dag.interval_min, horizon = dag.horizon_min ?? dag.deploy_min + 3 * interval;
  const pools = { default: 4, ...(dag.pools || {}) };
  const maxActive = dag.max_active_runs ?? 16;

  // 1. create runs
  const runs = [];
  for (let ld = dag.start_min ?? 0; ld + interval <= horizon; ld += interval) {
    const eligible = ld + interval;
    if (eligible <= dag.deploy_min && !dag.catchup && eligible + interval <= dag.deploy_min) continue; // skipped by catchup=false
    runs.push({ run_id: `run_${runs.length + 1}`, logical_min: ld, eligible_min: Math.max(eligible, dag.deploy_min), backfill: eligible < dag.deploy_min, state: "queued", start_min: null, end_min: null });
  }
  // 2. task instances
  const tis = [];
  for (const run of runs) for (const t of tasks) tis.push({ run_id: run.run_id, task_id: t.id, state: "none", try: 0, attempts: [], ready_min: null, sla_miss: false });
  const ti = (runId, taskId) => tis.find((x) => x.run_id === runId && x.task_id === taskId);
  const taskOf = new Map(tasks.map((t) => [t.id, t]));

  const used = Object.fromEntries(Object.keys(pools).map((p) => [p, 0]));
  const usage = []; // [time, pool, usedAfter]
  const events = []; // {time, kind, ...}
  const push = (e) => { events.push(e); events.sort((a, b) => a.time - b.time || a.seq - b.seq); };
  let seq = 0, now = 0;
  for (const run of runs) push({ time: run.eligible_min, kind: "run_eligible", run, seq: seq++ });

  const activeRuns = () => runs.filter((r) => r.state === "running").length;

  function evaluateRun(run) {
    for (const t of tasks) {
      const x = ti(run.run_id, t.id);
      if (x.state !== "none") continue;
      const ups = t.upstream.map((u) => ti(run.run_id, u).state);
      if (!ups.every((s) => TERMINAL.has(s))) {
        // all_success can short-circuit to upstream_failed as soon as one upstream failed
        if (t.trigger_rule === "all_success" && ups.some((s) => s === "failed" || s === "upstream_failed")) { x.state = "upstream_failed"; x.end_min = now; }
        continue;
      }
      const anyFail = ups.some((s) => s === "failed" || s === "upstream_failed");
      const allOk = ups.every((s) => s === "success");
      let decision;
      switch (t.trigger_rule) {
        case "all_success": decision = allOk ? "run" : ups.some((s) => s === "skipped") && !anyFail ? "skipped" : "upstream_failed"; break;
        case "all_done": decision = "run"; break;
        case "one_failed": decision = anyFail ? "run" : "skipped"; break;
        case "none_failed": decision = anyFail ? "upstream_failed" : "run"; break;
        default: throw new Error(`unknown trigger_rule ${t.trigger_rule}`);
      }
      if (decision === "run") { x.state = "scheduled"; x.ready_min = now; } else { x.state = decision; x.end_min = now; }
    }
    if (tis.filter((x) => x.run_id === run.run_id).every((x) => TERMINAL.has(x.state)) && run.state === "running") {
      run.state = tis.some((x) => x.run_id === run.run_id && (x.state === "failed" || x.state === "upstream_failed")) ? "failed" : "success";
      run.end_min = now;
    }
  }

  function startRuns() {
    for (const run of runs) {
      if (run.state !== "queued" || run.eligible_min > now || activeRuns() >= maxActive) continue;
      run.state = "running"; run.start_min = now;
      evaluateRun(run);
    }
  }

  function dispatch() {
    // oldest run first, then topological order: the usual fairness rule for backfills
    const order = new Map(tasks.map((t, i) => [t.id, i]));
    const runIdx = new Map(runs.map((r, i) => [r.run_id, i]));
    const ready = tis.filter((x) => x.state === "scheduled" && x.ready_min <= now)
      .sort((a, b) => runIdx.get(a.run_id) - runIdx.get(b.run_id) || order.get(a.task_id) - order.get(b.task_id));
    for (const x of ready) {
      const t = taskOf.get(x.task_id);
      if (used[t.pool] >= pools[t.pool]) continue;
      used[t.pool]++; usage.push([now, t.pool, used[t.pool]]);
      x.state = "running"; x.try++;
      const dur = Math.max(1, Math.round(t.duration_min * (1 + t.jitter * (2 * rnd() - 1))));
      const fails = rnd() < t.fail_prob;
      const attempt = { try: x.try, start_min: now, end_min: now + dur, queued_min: now - x.ready_min, outcome: fails ? "failed" : "success" };
      x.attempts.push(attempt);
      push({ time: now + dur, kind: "task_done", x, attempt, seq: seq++ });
    }
  }

  let guard = 0;
  while (events.length && guard++ < 200000) {
    const e = events.shift(); now = e.time;
    if (e.kind === "task_done") {
      const t = taskOf.get(e.x.task_id), run = runs.find((r) => r.run_id === e.x.run_id);
      used[t.pool]--; usage.push([now, t.pool, used[t.pool]]);
      if (e.attempt.outcome === "success") { e.x.state = "success"; e.x.end_min = now; }
      else if (e.x.try <= t.retries) {
        e.x.state = "up_for_retry";
        const delay = retryDelay(t, e.x.try, rnd);
        push({ time: now + delay, kind: "retry", x: e.x, seq: seq++ });
      } else { e.x.state = "failed"; e.x.end_min = now; }
      if (t.sla_min != null && TERMINAL.has(e.x.state) && now - run.eligible_min > t.sla_min) e.x.sla_miss = true;
      evaluateRun(run);
    } else if (e.kind === "retry") {
      e.x.state = "scheduled"; e.x.ready_min = now;
    }
    startRuns();
    for (const run of runs) if (run.state === "running") evaluateRun(run);
    startRuns();
    dispatch();
  }
  return { runs, taskInstances: tis, usage, pools, metrics: metrics(runs, tis) };
}

function metrics(runs, tis) {
  const attempts = tis.flatMap((x) => x.attempts);
  const done = runs.filter((r) => r.end_min != null);
  return {
    runs: runs.length,
    backfill_runs: runs.filter((r) => r.backfill).length,
    successful_runs: runs.filter((r) => r.state === "success").length,
    failed_runs: runs.filter((r) => r.state === "failed").length,
    task_attempts: attempts.length,
    retries: attempts.filter((a) => a.try > 1).length,
    sla_misses: tis.filter((x) => x.sla_miss).length,
    mean_queue_wait_min: attempts.length ? +(attempts.reduce((s, a) => s + a.queued_min, 0) / attempts.length).toFixed(1) : 0,
    last_run_end_min: done.length ? Math.max(...done.map((r) => r.end_min)) : null,
  };
}
