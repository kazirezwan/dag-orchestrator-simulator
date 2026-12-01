import { test } from "node:test";
import assert from "node:assert/strict";
import { simulate, topoSort, retryDelay } from "../src/simulator.js";

const DAY = 1440;
const base = (tasks, extra = {}) => ({ interval_min: DAY, start_min: 0, deploy_min: 3 * DAY, horizon_min: 4 * DAY, catchup: true, max_active_runs: 16, pools: { default: 8 }, tasks, ...extra });
const chain = [
  { id: "extract", duration_min: 30, jitter: 0 },
  { id: "transform", upstream: ["extract"], duration_min: 20, jitter: 0 },
  { id: "publish", upstream: ["transform"], duration_min: 5, jitter: 0 },
];

test("topological sort and validation", () => {
  assert.deepEqual(topoSort([{ id: "b", upstream: ["a"] }, { id: "a" }]).map((t) => t.id), ["a", "b"]);
  assert.throws(() => topoSort([{ id: "a", upstream: ["b"] }, { id: "b", upstream: ["a"] }]), /cycle/);
  assert.throws(() => topoSort([{ id: "a", upstream: ["zzz"] }]), /unknown task/);
});

test("dependencies are respected: a task starts only after all upstreams finished", () => {
  const r = simulate(base(chain));
  for (const x of r.taskInstances) {
    const t = chain.find((c) => c.id === x.task_id);
    for (const u of t.upstream || []) {
      const up = r.taskInstances.find((y) => y.run_id === x.run_id && y.task_id === u);
      assert.ok(x.attempts[0].start_min >= up.end_min, `${x.run_id}.${x.task_id} started before ${u}`);
    }
  }
  assert.equal(r.metrics.failed_runs, 0);
});

test("catchup=true backfills every missed interval; catchup=false only the latest", () => {
  const withCatchup = simulate(base(chain, { catchup: true }));
  const without = simulate(base(chain, { catchup: false }));
  assert.equal(withCatchup.metrics.backfill_runs, 2); // [0,1d) and [1d,2d) are late; [2d,3d) is due exactly at deploy
  assert.equal(withCatchup.runs.length, 4);
  assert.equal(without.metrics.backfill_runs, 0);
  assert.equal(without.runs.length, 2); // latest interval at deploy + one future run inside the horizon
});

test("max_active_runs limits concurrent runs during a backfill", () => {
  const r = simulate(base(chain, { max_active_runs: 1 }));
  const sorted = [...r.runs].sort((a, b) => a.start_min - b.start_min);
  for (let i = 1; i < sorted.length; i++) assert.ok(sorted[i].start_min >= sorted[i - 1].end_min);
});

test("pool slots are never exceeded", () => {
  const fan = [{ id: "start", duration_min: 1, jitter: 0 }, ...Array.from({ length: 6 }, (_, i) => ({ id: `api_${i}`, upstream: ["start"], duration_min: 15, jitter: 0, pool: "api" }))];
  const r = simulate(base(fan, { pools: { default: 8, api: 2 } }));
  const maxApi = Math.max(...r.usage.filter(([, p]) => p === "api").map(([, , n]) => n));
  assert.equal(maxApi, 2);
  assert.ok(r.metrics.mean_queue_wait_min > 0);
});

test("retries use exponential backoff and are capped", () => {
  const t = { retry_delay_min: 5, backoff: 2, max_retry_delay_min: 30 };
  assert.deepEqual([1, 2, 3, 4, 5].map((a) => retryDelay(t, a)), [5, 10, 20, 30, 30]);
});

test("a task that always fails exhausts retries, downstream becomes upstream_failed, run fails", () => {
  const tasks = [{ id: "flaky", duration_min: 10, jitter: 0, fail_prob: 1, retries: 2, retry_delay_min: 5 }, { id: "after", upstream: ["flaky"], duration_min: 5 }];
  const r = simulate(base(tasks, { catchup: false }));
  const x = r.taskInstances.find((y) => y.run_id === r.runs[0].run_id && y.task_id === "flaky");
  assert.equal(x.attempts.length, 3);
  assert.equal(x.state, "failed");
  assert.equal(r.taskInstances.find((y) => y.run_id === r.runs[0].run_id && y.task_id === "after").state, "upstream_failed");
  assert.equal(r.runs[0].state, "failed");
  // backoff between attempts: 5 then 10 minutes (±10% jitter)
  const gap1 = x.attempts[1].start_min - x.attempts[0].end_min, gap2 = x.attempts[2].start_min - x.attempts[1].end_min;
  assert.ok(gap1 >= 4 && gap1 <= 6 && gap2 >= 9 && gap2 <= 11, `${gap1} ${gap2}`);
});

test("trigger rules: one_failed alert runs only on failure, all_done cleanup always runs", () => {
  const mk = (p) => [
    { id: "load", duration_min: 10, jitter: 0, fail_prob: p },
    { id: "alert", upstream: ["load"], trigger_rule: "one_failed", duration_min: 1 },
    { id: "cleanup", upstream: ["load"], trigger_rule: "all_done", duration_min: 1 },
  ];
  const ok = simulate(base(mk(0), { catchup: false }));
  const bad = simulate(base(mk(1), { catchup: false }));
  const st = (r, id) => r.taskInstances.find((y) => y.run_id === r.runs[0].run_id && y.task_id === id).state;
  assert.equal(st(ok, "alert"), "skipped");
  assert.equal(st(bad, "alert"), "success");
  assert.equal(st(ok, "cleanup"), "success");
  assert.equal(st(bad, "cleanup"), "success");
});

test("SLA misses are flagged when a task finishes too long after the run became eligible", () => {
  const tasks = [{ id: "slow", duration_min: 90, jitter: 0, sla_min: 60 }, { id: "fast", duration_min: 10, jitter: 0, sla_min: 60 }];
  const r = simulate(base(tasks, { catchup: false }));
  assert.ok(r.taskInstances.filter((x) => x.task_id === "slow").every((x) => x.sla_miss));
  assert.ok(r.taskInstances.filter((x) => x.task_id === "fast").every((x) => !x.sla_miss));
});

test("simulation is deterministic for a seed", () => {
  const tasks = [{ id: "a", duration_min: 10, jitter: 0.5, fail_prob: 0.3, retries: 3 }, { id: "b", upstream: ["a"], duration_min: 10, jitter: 0.5, fail_prob: 0.3, retries: 1 }];
  assert.deepEqual(simulate(base(tasks), { seed: 4 }).metrics, simulate(base(tasks), { seed: 4 }).metrics);
});
