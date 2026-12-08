<!--
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

   http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Design of Scheduled Table Maintenance 2.0 in Gravitino

## 1. Background

[Table Maintenance Service (TMS)](table-maintenance-service-design.md) already runs in-process on
the main server with three db-scheduler pools, Govern Policy content for triggers and job options,
soft-slot claims in `table_maintenance_action`, and per-snapshot metrics in
`table_snapshot_metrics`.

Concrete problems on the **Scheduled (cron) path** today:

1. Expand / cron walks covered tables in **catalog order** and stops at a batch limit; worst tables
   are not preferred. db-scheduler has no notion of `score-expr`, so it cannot implement
   worst-first by itself.
2. Trigger evaluation happens **after** a Spark maintenance job starts, so healthy tables still
   consume slots. Metrics used for planning are not kept warm on a clear observe path separate from
   maintenance execution.
3. There is **no metalake-wide cap** on maintenance jobs in flight across servers.
4. There is **no maintenance window**: a Scheduled policy runs until the batch is drained, with no
   wall-clock end tied to `timeTrigger`.

Scheduled Table Maintenance 2.0 still uses db-scheduler to fire each Scheduled policy run on its
cron and to ensure only one node executes that run. Ranking by score happens in that run's
application code. Metrics used for ranking are collected by **dedicated Spark stats jobs on an independent
schedule**. The design also adds a **cluster-wide concurrency cap** and an optional
**maintenance window**.

---

## 2. Goals

1. **Collect metrics with dedicated Spark stats jobs on an independent schedule.** Keep statistics
   used for ranking up to date via configurable stats jobs, separate from Scheduled maintenance
   cron. Job granularity (per-table vs batch) is fixed in the implementing PR.
2. **Submit worst tables first.** When a Scheduled policy is due, evaluate `trigger-expr` /
   `score-expr` on the server from stored metrics, then attempt submits in descending score order
   (tie-break on table identifier), ranked per policy. Tables without required metrics are still
   eligible in this run, but are attempted **after** all scored candidates.
3. **Limit concurrent maintenance jobs.** Support a metalake-wide maximum on in-flight maintenance
   jobs. When the limit is reached, stop submitting in this run and leave the rest for the next
   run.
4. **Optional maintenance window.** Allow `timeTrigger` plus an optional duration. Submit only
   while the window is open (under the concurrency limit); when it closes, stop new submits and let
   running jobs finish.

---

## 3. Non-Goals

1. **Changing commit / on-write behavior.** Commit-triggered mode still measures inside the job and
   does no score ordering. Existing same-table exclusion, soft-slot / `minIntervalMs`, and
   nearest-policy resolution stay as they are.
2. **Replacing db-scheduler or adding a cluster-wide score scheduler.** db-scheduler still fires
   each Scheduled policy run on cron; ranking stays in that run's application code.
3. **Implementing worst-first via db-scheduler `enablePriority`.** A shared-pool static priority
   cannot express dynamic `score-expr` or keep per-policy ranking isolated.
4. **Cancelling in-flight Spark jobs when a window closes.** Only stop new submits; running jobs
   finish normally.
5. **Strict global score order across policies.** Ranking is best-effort within one policy.
   Industry peers also prioritize under budgets/quotas rather than guaranteeing a total order.

---

## 4. Solution Investigations

### 4.1 Worst-first: why today's db-scheduler is not enough

Worst-first means: when a Scheduled policy is due, evaluate that policy's `score-expr` on its
candidate tables, sort descending, and attempt maintenance submits from the highest score until the
maintenance window ends or the concurrency limit is hit. Different policies must not share one
global score/priority queue. Strict start-time ordering across all tables is not required.

| Approach | What it does | Why it fails or fits | Decision |
| -------- | ------------ | -------------------- | -------- |
| Keep walk-order + batch limit (today) | Expand truncates in catalog order; cron pool picks by due time | No score; cannot tell which tables should be maintained first | Rejected for ranking |
| db-scheduler `enablePriority` | Due tasks fetched `order by priority desc, execution_time asc` | `priority` is a static `SMALLINT`, not dynamic `score-expr`; **different policies share one pool and preempt each other** | Rejected |
| New cluster-wide “score scheduler” | A global ordered queue across nodes | Overkill for ranking; couples policies together | Rejected |
| **Rank in the policy run's application code; db-scheduler only fires the run** | Cron fires this policy's run (only one node executes it); application code reads stored metrics, scores, sorts, and attempts submits highest first | Matches per-policy isolation; peers also plan then dispatch | **Chosen direction** |

**Industry vs Gravitino (who collects metrics / who ranks / who executes):**

| System | Who collects metrics? | Who ranks / prioritizes? | Who executes maintenance? | Strict score order? |
| ------ | --------------------- | ------------------------ | ------------------------- | ------------------- |
| **Amoro** | **AMS** periodically refreshes Iceberg metadata / table summary | **AMS** OptimizingQueue (Quota / Balanced) | Optimizer workers | No (preferential admission) |
| **Floe** | **Floe process** health assessment on its schedule | **Floe scheduler** debt score under budgets | Spark / Trino | No (budget prioritization) |
| **OpenHouse** | Separate **stats Spark jobs** (and analyzer paths); own cron per job type | Jobs Scheduler / optimizer scheduler select work | Spark apps | No |
| **Gravitino today** | Often inside / after maintenance Spark jobs; cron does not plan from them | Catalog walk order + due time | Spark via db-scheduler | No score order |

**Conclusion:** db-scheduler continues to fire Scheduled policy runs on cron. Worst-first is **not**
a new cluster scheduling product, and **not** `enablePriority`. It is best-effort ranking in that
policy run's application code before submit.

### 4.2 Metrics collection: independent periodic refresh

#### 4.2.1 How industry collects metrics

Peers keep metrics warm on a **separate periodic schedule**, not tied to “maintenance cron just
fired” and not as a hard “collection must finish, then maintenance must start” pipeline:

| System | When / how collection runs | Coupled to maintenance cron? |
| ------ | -------------------------- | ---------------------------- |
| **Amoro** | AMS periodically refreshes managed tables (default on the order of minutes); continuous sweep | No — refresh is its own loop; optimizing consumes `PENDING` state |
| **Floe** | Floe process runs health assessment on its own scheduler / configured cadence | No — health is kept warm; maintenance uses schedules / windows / budgets |
| **OpenHouse** | Stats are a **separate job type** with its own cron; scheduler scans tables and typically submits **one stats Spark job per table** | No — stats cron and maintenance crons are configured independently |

They also do **not** require a global “all tables collected” barrier before any maintenance can run.
For **score / metric-driven** work, peers typically skip a table without usable metrics that round.
Gravitino 2.0 instead still allows those tables in the same run, but only **after** scored
candidates (see ranking in the proposal).

| Option | Idea | Decision |
| ------ | ---- | -------- |
| Collect only inside maintenance Spark (today) | Too late for planning | Rejected as primary path |
| Collect only at maintenance cron start | Blocks / starves maintenance for large policies; competes for the same cap | Rejected as primary path |
| **Independent periodic Spark stats jobs** | Configurable collection schedule submits dedicated stats Spark jobs that write stored metrics; Scheduled maintenance reads what is already stored | **Chosen** |

#### 4.2.2 Trade-off: independent planner / control-plane process vs Spark collector

Under the independent-schedule rule, Gravitino still must choose **who performs the collection
work**:

| Approach | What it is | Pros | Cons | Decision |
| -------- | ---------- | ---- | ---- | -------- |
| Independent planner / control-plane process | A server-side or sidecar loop (Amoro AMS–style / Floe-style) periodically loads Iceberg metadata (and light derived metrics) and writes `table_snapshot_metrics` | Low coupling to Spark capacity; can run frequently; closer to Amoro/Floe; does not consume maintenance job slots | New lifecycle, catalog auth, and ops burden on the control plane; deep file-level stats need extra scan logic; high memory use can hurt Gravitino server performance | Deferred (future enhancement) |
| **Dedicated Spark stats jobs (chosen)** | OpenHouse-style stats jobs on their own cron (submitted by a scheduler; OpenHouse commonly uses one Spark app per table) writing the same metrics store | Reuses `IcebergUpdateStatsAndMetricsJob` and the existing Job / Spark stack; natural parallelism across tables; ships without a new collector daemon | Competes for Spark cluster resources; slower / costlier for high table counts | **Chosen for 2.0** |

**Chosen for Gravitino 2.0:** **dedicated Spark stats jobs on an independent periodic schedule**
(separate from each policy's maintenance `timeTrigger`), writing `table_snapshot_metrics`.

### 4.3 Where to evaluate trigger and score

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Keep evaluation inside Spark only (today) | No server-side change | Slot wasted on non-candidates; no score order | Rejected |
| **Server evaluates first; Spark re-evaluates if snapshot changed** | Ranks before submit from stored metrics; still correct when the table snapshot moves after admit | Depends on independent collection keeping metrics fresh enough for the first pass | **Chosen** |

**Chosen:** the Scheduled policy run evaluates `trigger-expr` / `score-expr` on the server from stored
metrics (same `QLExpressionEvaluator` rules as the optimizer), sorts, and submits. After the Spark
maintenance job starts, if it finds the table snapshot has changed since that server-side decision,
it **re-evaluates** before proceeding.

---

## 5. Proposal

### 5.1 Scheduled policy run lifecycle

```
  independent metrics collection (own schedule)
           │
           ▼
  table_snapshot_metrics (stored)
           │
  timeTrigger fires (policy-expand due)
           │
           ▼
  ┌─────────────────────────────┐
  │ Build covered table set     │  NearestPolicyTableEnumerator (no early walk-limit for ranking)
  └─────────────┬───────────────┘
                │
                ▼
  ┌─────────────────────────────┐
  │ Split by stored metrics     │  has metrics → score path; missing → unscored tail
  │ Evaluate trigger + score    │  QLExpressionEvaluator on stored metrics
  │ Drop false / negative       │  (scored path only)
  │ Sort desc score, tie id     │  then append missing-metrics tables (id order)
  └─────────────┬───────────────┘
                │
                ▼
  ┌─────────────────────────────┐
  │ Submit loop (scored first,  │
  │  then unscored tail)        │
  │  - window still open?       │
  │  - try claim (cap)          │
  │  - table not occupied?      │
  │  - submit cron-job / Spark  │
  │  - else stop (next cron)    │
  └─────────────────────────────┘
```

db-scheduler still owns **when** the Scheduled policy run starts and that only one node executes
it. Ranking and submit attempts are ordinary application code. Different policies' runs may execute
on different nodes at the same time; they share only the metalake cap, not a global priority queue.

### 5.2 Metrics collection

Run **dedicated Spark stats jobs** on a **configurable independent schedule**, decoupled from each
policy's maintenance `timeTrigger`, and write into `table_snapshot_metrics` for the planner to read.
Snapshot expiration and orphan file removal skip score-oriented collection and run when due.
Schedule knobs and job wiring land in the implementing PR.

### 5.3 Ranking and submit order

In the Scheduled policy run:

1. Partition covered tables by whether stored metrics exist for `(table, policy)`.
2. For tables **with** metrics: evaluate `trigger-expr` → boolean; false → drop. Evaluate
   `score-expr` → long; negative → drop. Sort remaining by score descending; tie-break
   `NameIdentifier` string ascending.
3. For tables **without** metrics: do not score; append them **after** the scored list, ordered by
   `NameIdentifier` string ascending. They may still be submitted in this run; Spark re-evaluates if
   the snapshot changed after admit.
4. Attempt claim + submit in that combined order (scored first, unscored last) until the window
   closes or the cap rejects a claim.

The planner works one policy at a time; scores are never compared across policies through the
scheduler queue.

### 5.4 Cluster-wide concurrency cap

Optional metalake property `gravitino.auto.maintenance.maxInFlightJobs` (int; unset or ≤0 means
unlimited). After ranking, walk candidates and **claim one at a time**. If the cap is full, **stop
this run**; remaining candidates wait for the next Scheduled cron. Do not precompute a free-slot
count and batch-enqueue. Same-table mutual exclusion remains as today. Exact counter source is fixed
in the implementing PR.

### 5.5 Maintenance window

Optional `windowDurationMs` on Scheduled policy content next to `timeTrigger` (window start). If
set, it must be `> 0`; window open = `[cronFireTime, cronFireTime + windowDurationMs)`. Before each
submit, if `now >= windowEnd`, stop new submits in this run; do not cancel running jobs. Omit the
field to keep attempting ranked submits under the cap only (or until the cap stops this run).

### 5.6 User process

1. Admin configures independent metrics collection schedule and metalake max in-flight.
2. Admin creates/updates a Scheduled policy with `timeTrigger` and optional `windowDurationMs`.
3. Collection keeps stored metrics fresh on its own cadence.
4. At maintenance cron fire, TMS ranks tables with metrics first, appends tables without metrics,
   and attempts submits under the cap while the window is open.
5. After the window closes or the cap stops this run, remaining tables wait for the next Scheduled
   cron.

### 5.7 Implementation sketch

```
Spark stats jobs (own schedule) ──► table_snapshot_metrics

policy-expand (due)   // db-scheduler fires the run
    │
    ├─► rank candidates from stored metrics (evaluator)
    │
    └─► loop scored first, then unscored:
          window open? ──no──► stop
          try claim (cap + same-table)? ──no──► stop (wait next cron)
          yes ──► cron-job submit ──► MaintenanceJobManager.submitAndBind
```

| Component | Change |
| --------- | ------ |
| Metrics collection | Independent-schedule dedicated Spark stats jobs writing stored metrics |
| `CronJobPlanner` / expand planner | Evaluate → sort → claim-one-by-one under cap/window |
| Cap accounting | Admit-time claim against metalake max in-flight |
| Policy content | Optional `windowDurationMs` |
| Metalake properties | Cap key + validation |

---

## 6. Configuration

Config is split by lifetime, same style as
[TMS](table-maintenance-service-design.md) §7: cluster-static knobs in `gravitino.conf`,
metalake-scoped limits as metalake properties, and per-policy timing on policy content.

| Layer | Owns | Examples |
| ----- | ---- | -------- |
| `gravitino.conf` | Independent metrics / stats job scheduling (cluster-wide) | §6.1 |
| Metalake property | In-flight maintenance job cap for that metalake | §6.2 |
| Policy content | Maintenance window for that Scheduled policy | §6.3 |

Auth, scheduler pools, and `minIntervalMs` stay as in TMS; this design only adds Scheduled 2.0
knobs. Exact key names may be adjusted in the implementing PR; semantics below are normative.

### 6.1 Metrics collection (`gravitino.conf`)

Independent of each policy's `timeTrigger`. When disabled or unset schedule, no dedicated stats
jobs run; ranking still uses whatever is already in `table_snapshot_metrics`, and missing-metrics
tables go last as in §5.3.

| Key | Default | Description |
| --- | ------- | ----------- |
| `gravitino.maintenance.metrics.enabled` | `true` | Master switch for dedicated Spark stats jobs |
| `gravitino.maintenance.metrics.scheduleCron` | (TBD in implementing PR) | Cron for the stats collection run (Quartz-style, same family as `timeTrigger`) |
| `gravitino.maintenance.metrics.maxInFlightStatsJobs` | (TBD) | Optional cap on concurrent stats Spark jobs (separate from maintenance cap) |

```properties
gravitino.maintenance.metrics.enabled = true
gravitino.maintenance.metrics.scheduleCron = 0 0 */6 * * ?
gravitino.maintenance.metrics.maxInFlightStatsJobs = 16
```

### 6.2 Cluster-wide concurrency cap (metalake property)

| Property | Type | Required | Description |
| -------- | ---- | -------- | ----------- |
| `gravitino.auto.maintenance.maxInFlightJobs` | int | no | Max live **maintenance** jobs in the metalake; unset or ≤0 means unlimited |

Set via the existing metalake update API. Does not limit stats collection jobs (§6.1).

### 6.3 Maintenance window (policy content)

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `timeTrigger` | string | yes for Scheduled | Existing cron; window **start** when a duration is set |
| `windowDurationMs` | long | no | Window length from fire time; must be `> 0` if set; omit = no wall-clock end |

```json
{
  "content": {
    "timeTrigger": "0 0 2 * * ?",
    "windowDurationMs": 7200000,
    "jobOptions": {}
  }
}
```

---

## 7. Task Breakdown

### Phase 0 — Spikes

- [ ] Spike cap counter source (`job_run_meta` vs in-flight claims) under multi-node submit
- [ ] Spike dedicated Spark stats job scheduling (coverage order, schedule knobs, per-table vs batch)

### Phase 1 — Cap and window primitives

- [ ] Add metalake property for `maxInFlightJobs` + validation/docs
- [ ] Implement admit-time claim against metalake max before Scheduled submit
- [ ] Add `windowDurationMs` to policy content (API, DTO, serde, OpenAPI)
- [ ] Enforce window end in Scheduled submit path
- [ ] Unit tests for cap races (two nodes / last slot) and window boundary

### Phase 2 — Ranking and metrics path

- [ ] Add `gravitino.maintenance.metrics.*` conf keys and wire dedicated Spark stats jobs
- [ ] Server-side trigger/score evaluation from stored metrics
- [ ] Sort scored candidates (score desc, identifier asc); append missing-metrics tables last;
      remove walk-order early truncate for scored types
- [ ] Unit + integration tests for rank→submit ordering (scored first, unscored last) and policy
      isolation (no `enablePriority`)

### Phase 3 — Polish

- [ ] Document conf / metalake / policy knobs in `docs/` and cross-link TMS design
- [ ] Validate OpenAPI with `./gradlew :docs:build`

---

## 8. References

1. [Design of Table Maintenance Service in Gravitino](table-maintenance-service-design.md) (Apache
   PR [#13386](https://github.com/apache/gravitino/pull/13386), issue [#13488](https://github.com/apache/gravitino/issues/13488))
2. `IcebergUpdateStatsAndMetricsJob` — `maintenance/jobs/.../iceberg/`
3. `Recommender.recommendForOneStrategy` — `maintenance/optimizer/.../recommender/`
4. `QLExpressionEvaluator` / `TriggerExprEvaluator` — `maintenance/optimizer-api/`
5. `CronJobPlanner` / `MaintenanceCronSubmitPipeline` — `plugins/maintenance/.../scheduler/job/cron/`
6. Amoro self-optimizing / AMS refresh; Floe health + scheduler; OpenHouse Jobs Scheduler / stats jobs
7. Product PRD: Scheduled Table Maintenance 2.0
