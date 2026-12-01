# DAG orchestrator simulator

[![CI + Pages](https://github.com/kazirezwan/dag-orchestrator-simulator/actions/workflows/ci-pages.yml/badge.svg)](https://github.com/kazirezwan/dag-orchestrator-simulator/actions/workflows/ci-pages.yml)

**Live demo:** https://kazirezwan.github.io/dag-orchestrator-simulator/

A deterministic, discrete-event simulator of the scheduling semantics that orchestrators like Airflow
implement — so you can see, on a timeline, what a backfill, a flaky source, a small pool or an SLA does
to a pipeline before it happens in production.

## Semantics implemented (`src/simulator.js`)

| Concept | Behaviour |
|---|---|
| Schedule | one run per interval; the run for `[t, t+interval)` becomes eligible at `t+interval` |
| `catchup` | `true` backfills every missed interval at deploy time; `false` creates only the latest |
| `max_active_runs` | caps concurrent runs, so a backfill drains in order |
| Pools | per-resource slot limits; older runs and upstream tasks are dispatched first |
| Retries | `retry_delay × backoff^(try−1)`, capped at `max_retry_delay_min`, ±10% jitter |
| Trigger rules | `all_success` (default, short-circuits to `upstream_failed`), `all_done`, `one_failed`, `none_failed`; skips propagate |
| SLA | a task finishing more than `sla_min` after its run became eligible is flagged |
| Validation | unknown upstreams and cycles are rejected (Kahn's algorithm) |

Durations get seeded jitter and failures are Bernoulli draws from a seeded PRNG, so a given seed always
reproduces the same timeline. Metrics include runs succeeded and failed, backfill runs, retries, SLA misses
and mean time waiting for a pool slot.

## Example DAGs (`examples/`)

- **daily-elt.json** — two extracts → stage → marts → DQ → publish, with a failure alert (`one_failed`) and
  an `all_done` cleanup, deployed four days late with `max_active_runs: 2`.
- **flaky-api-fanout.json** — six pulls from a partner API with a 3-slot pool, 25% failure rate and
  exponential backoff, merged with `none_failed`.
- **sla-pressure.json** — an hourly job whose duration variance causes SLA misses.

## Tests

`npm test` — 10 cases (CI on Node 20/22/24): topological validation, dependency ordering, catchup vs no
catchup, `max_active_runs`, pool limits, backoff schedule, retry exhaustion and `upstream_failed`
propagation, trigger rules, SLA flags and determinism. CI also simulates every example DAG; Pages deploys
only after both pass.

## Limitations

A model, not a scheduler: no sensors, deferrable operators, dynamic task mapping or cron edge cases
(DST, irregular schedules). Times are minutes from an arbitrary epoch.

MIT licence.
