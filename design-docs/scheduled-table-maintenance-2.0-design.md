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
   used for ranking up to date via configurable stats jobs (typically one job per table), separate
   from Scheduled maintenance cron.
2. **Submit worst tables first.** When a Scheduled policy is due, evaluate `trigger-expr` /
   `score-expr` on the server from stored metrics, then attempt submits in descending score order
   (tie-break on table identifier), ranked per policy. Tables without required metrics are not
   submitted for score-based maintenance in this run.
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
6. **Cross-metalake caps and deferred PRD follow-ons.** The concurrency limit is per metalake only.
   Snapshot-id skip before re-measure, cross-policy merge ranking, fallback sort keys for unscored
   types, and backlog summary APIs are left for later.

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
| **Gravitino 2.0 (intended)** | **Dedicated Spark stats jobs** on an independent schedule into stored metrics | **Application code in the Scheduled policy run** (`score-expr`) | Spark via db-scheduler submits | No (best-effort within a policy) |

**Conclusion:** db-scheduler continues to fire Scheduled policy runs on cron. Worst-first is **not**
a new cluster scheduling product, and **not** `enablePriority`. It is best-effort ranking in that
policy run's application code before submit.

### 4.2 Metrics collection: independent periodic refresh

Ranking on the server needs stored metrics. Measuring only inside each maintenance Spark job is too
late (slots already consumed). Starting collection only when the maintenance cron fires also couples
observe to execute and can delay maintenance when many tables are attached.

#### 4.2.1 How industry collects metrics

Peers keep metrics warm on a **separate periodic schedule**, not tied to “maintenance cron just
fired” and not as a hard “collection must finish, then maintenance must start” pipeline:

| System | When / how collection runs | Coupled to maintenance cron? |
| ------ | -------------------------- | ---------------------------- |
| **Amoro** | AMS periodically refreshes managed tables (default on the order of minutes); continuous sweep | No — refresh is its own loop; optimizing consumes `PENDING` state |
| **Floe** | Floe process runs health assessment on its own scheduler / configured cadence | No — health is kept warm; maintenance uses schedules / windows / budgets |
| **OpenHouse** | Stats are a **separate job type** with its own cron; scheduler scans tables and typically submits **one stats Spark job per table** | No — stats cron and maintenance crons are configured independently |

They also do **not** require a global “all tables collected” barrier before any maintenance can run.
For **score / metric-driven** work, a table without usable metrics is simply not executed that
round; collection continues and later rounds pick it up.

| Option | Idea | Decision |
| ------ | ---- | -------- |
| Collect only inside maintenance Spark (today) | Too late for planning | Rejected as primary path |
| Collect only at maintenance cron start | Blocks / starves maintenance for large policies; competes for the same cap | Rejected as primary path |
| **Independent periodic Spark stats jobs** | Configurable collection schedule submits dedicated stats Spark jobs (typically per table) that write stored metrics; Scheduled maintenance reads what is already stored | **Chosen** |

#### 4.2.2 Trade-off: independent planner / control-plane process vs Spark collector

Under the independent-schedule rule, Gravitino still must choose **who performs the collection
work**:

| Approach | What it is | Pros | Cons | Decision |
| -------- | ---------- | ---- | ---- | -------- |
| Independent planner / control-plane process | A server-side or sidecar loop (Amoro AMS–style / Floe-style) periodically loads Iceberg metadata (and light derived metrics) and writes `table_snapshot_metrics` | Low coupling to Spark capacity; can run frequently; closer to Amoro/Floe; does not consume maintenance job slots | New lifecycle, catalog auth, and ops burden on the control plane; deep file-level stats need extra scan logic | Deferred (future enhancement) |
| **Dedicated Spark stats jobs (chosen)** | OpenHouse-style stats jobs on their own cron (commonly **one Spark app per table**, submitted by a scheduler) writing the same metrics store | Reuses `IcebergUpdateStatsAndMetricsJob` and the existing Job / Spark stack; natural parallelism across tables; ships without a new collector daemon | Competes for Spark cluster resources; slower / costlier for high table counts | **Chosen for 2.0** |

**Chosen for Gravitino 2.0:** **dedicated Spark stats jobs on an independent periodic schedule**
(separate from each policy's maintenance `timeTrigger`), typically one stats job per table (or a
small batch if implementation proves it), writing `table_snapshot_metrics`. Reuse in-tree
measurement via `IcebergUpdateStatsAndMetricsJob` (or a thin wrapper) and TMS / Job submission.
Do **not** fold collection into the maintenance job start path. A control-plane metadata refresh
path remains a possible later optimization, not the 2.0 primary collector.

#### 4.2.3 Gravitino behavior

1. Operators configure when metrics collection runs (separate from each policy's `timeTrigger`).
   Collection should cover the managed table set over successive runs (prefer stale /
   never-collected tables first when capacity is limited).
2. When Scheduled maintenance is due, the policy run ranks from **currently stored** metrics and
   attempts submits. It does not wait for an in-progress global collection job to finish.
3. **If a table has no required metrics yet, it is not a score-based candidate this run** and is not
   submitted for score-based maintenance until a later collection has written metrics:

| System | If metrics / evaluation are missing for a table? |
| ------ | ------------------------------------------------ |
| **Amoro** | Table is not moved to `PENDING` for new optimizing; optimizers do not pick it for that work until refresh evaluates it |
| **Floe** | Metric-gated ops (health / `triggerConditions`) do not run for that table until health is available |
| **OpenHouse** | Optimizer path typically creates no `PENDING` work without usable `table_stats`; waits for a later stats/analyzer cycle |
| **Gravitino 2.0** | No score-based submit this run; eligible after a later collection writes metrics |

4. Snapshot expiration and orphan file removal continue to skip score-oriented refresh and run when
   due.
5. Metrics collection is implemented as **dedicated Spark stats jobs** on that independent schedule
   (schedule knobs and job wiring land in the implementing PR).

### 4.3 Where to evaluate trigger and score

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Keep evaluation inside Spark (today) | No server-side change | Slot wasted on non-candidates; no score order | Rejected |
| **Evaluate on the server from stored metrics** | Reuses evaluator + metrics table; ranks before submit | Depends on independent collection keeping metrics fresh enough | **Chosen** |
| Call optimizer CLI / Recommender process out-of-band | Reuses `recommendForOneStrategy` verbatim | Extra process; duplicates TMS scheduling | Rejected |

**Chosen:** evaluate in the expand/cron planner with stored metrics and the same
`QLExpressionEvaluator` rules the optimizer uses. Sort descending by score; drop negatives. Do not
host a separate optimizer process only for ranking.

### 4.4 Cluster-wide concurrency cap

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Precompute “free slots = K” then enqueue top-K | Looks simple | Stale under concurrent policy runs; queued-but-not-started work may not count yet | Rejected |
| Leader-elected scheduler + in-memory counter | Simple on one node | Needs lease; split-brain risk | Rejected |
| **Attempt claim one table at a time; stop when claim fails for cap** | Cap checked at admit time; matches best-effort ranking; no batch guess of K | Policies may race for shared cap (accepted; same class of trade-off as peer systems) | **Chosen direction** |

**Chosen direction:** after sorting within the policy, walk candidates highest score first and
**try to claim then submit one by one**. Do not first read a remaining-slot count and batch-schedule
that many jobs. When a claim fails because the metalake cap is full (or the window closed), **stop
this run**; remaining candidates wait for the next Scheduled cron. Exact counter source
(`table_maintenance_action` claims and/or `job_run_meta`) is fixed in the implementing PR; claims
should be acquired before work is treated as admitted so the cap stays meaningful.

### 4.5 Maintenance window representation

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Global gravitino.conf window | One knob | Cannot differ per policy | Rejected |
| **Duration on Scheduled policy content (chosen)** | Start already = `timeTrigger`; per-policy control | Per-policy validation | **Chosen** |
| Separate calendar entity | Flexible recurrence exceptions | New store; overkill for 2.0 | Rejected |

**Chosen:** add optional `windowDurationMs` next to `timeTrigger` on policy execution content.
Window open = from cron fire time until `fire + duration`. Absent duration means keep attempting
ranked submits under the cap only (or until the cap stops this run).

---

## 5. Proposal

### 5.0 Requirement map

| Id | Requirement | Remaining work |
| -- | ----------- | -------------- |
| R1 | Independent scheduled Spark stats jobs; server-side trigger/score from stored metrics | Stats job schedule + `IcebergUpdateStatsAndMetricsJob` wiring; wire evaluation |
| R2 | Enumerate tables that have metrics, score, attempt submit highest first **per policy** (best-effort) | Remove walk-order early truncate; exclude tables without metrics; sort then claim-one-by-one |
| R3 | Metalake max in-flight; stop when claim fails for cap; leftovers wait for the next cron | Property + admit-time claim accounting |
| R4 | Optional window = `timeTrigger` + duration; close → stop submit, do not cancel running | New content field + gate before each submit |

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
  │ Require stored metrics      │  no metrics → not a score-based candidate this run
  │ Evaluate trigger + score    │  QLExpressionEvaluator on stored metrics (R1)
  │ Drop false / negative       │
  │ Sort desc score, tie id     │  (R2); per policy — not via enablePriority
  └─────────────┬───────────────┘
                │
                ▼
  ┌─────────────────────────────┐
  │ Submit loop (highest first) │
  │  - window still open? (R4)  │
  │  - try claim (cap) (R3)     │
  │  - table not occupied?      │
  │  - submit cron-job / Spark  │
  │  - else stop (next cron)    │
  └─────────────────────────────┘
```

db-scheduler still owns **when** the Scheduled policy run starts and that only one node executes
it. Ranking and submit attempts are ordinary application code. Different policies' runs may execute
on different nodes at the same time; they share only the metalake cap, not a global priority queue.
Industry peers likewise use preferential admission rather than a strict global score order.

### 5.2 Metrics collection (R1)

- Run **dedicated Spark stats jobs** on a **configurable independent schedule**, decoupled from each
  policy's maintenance `timeTrigger`.
- Prefer **one stats Spark job per table** (OpenHouse-style), reusing
  `IcebergUpdateStatsAndMetricsJob` (or a thin wrapper).
- Persist into `table_snapshot_metrics` (or successor storage) for the planner to read.
- Do not make “measure only after maintenance Spark has started” the primary Scheduled planning
  path.
- Snapshot expiration and orphan file removal skip score-oriented collection requirements and run
  when due.
- Document collection schedule knobs in the implementing PR.

### 5.3 Ranking (R1 + R2)

Reuse optimizer semantics in the Scheduled policy run:

1. For each covered table, require stored metrics for `(table, policy)`. **If metrics are missing,
   do not submit score-based maintenance for that table in this run.**
2. Evaluate `trigger-expr` → boolean; false → drop.
3. Evaluate `score-expr` → long; negative → drop.
4. Sort remaining candidates by score descending; tie-break `NameIdentifier` string ascending.
5. Attempt claim + submit in that order until the window closes or the cap rejects a claim.

The planner works one policy at a time; scores are never compared across policies through the
scheduler queue. Tables that lacked metrics become eligible only after a later collection writes
metrics and a later Scheduled run ranks them.

### 5.4 Cluster-wide concurrency cap (R3)

#### Storage

Metalake property (preferred over a new table so REST already supports set/unset):

| Property | Type | Required | Description |
| -------- | ---- | -------- | ----------- |
| `gravitino.auto.maintenance.maxInFlightJobs` | int | no | Max live maintenance jobs in the metalake; unset or ≤0 means "unlimited" (legacy behavior) |

Exact key and counter implementation are finalized in the implementing PR.

#### Behavior

Walk the ranked list and **claim one candidate at a time**. If the cap is full, **stop this run**.
Do not precompute a free-slot count and batch-enqueue that many jobs. Do not require
resume-when-a-slot-frees in the same run; the next `timeTrigger` builds a fresh covered set and
ranks again. Same-table mutual exclusion remains as today.

### 5.5 Maintenance window (R4)

#### Policy content

Extend Scheduled execution content:

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `timeTrigger` | string | yes for Scheduled | Existing cron (window **start**) |
| `windowDurationMs` | long | no | Window length from fire time; omit = drain under cap only |

Validation: if set, `windowDurationMs > 0`. Mutually exclusive rules with `commitTrigger` unchanged.

#### Enforcement

Before each candidate submit, compute `windowEnd = cronFireTime + windowDurationMs` (when duration
present). If `now >= windowEnd`, stop submitting in this run; do not cancel running jobs.

### 5.6 API changes

#### Metalake property for cap

**Old behavior:** no metalake-level maintenance concurrency limit.

**New behavior:** optional property. Servers enforce on Scheduled submits that share the
cap accounting path.

**Migration:** unset property → unlimited (current behavior).

#### Policy content duration

**Old behavior:** Scheduled policies only have `timeTrigger`.

**New behavior:** optional `windowDurationMs` on Iceberg maintenance policy contents that support
Scheduled mode.

**Migration:** existing policies omit the field → drain under the cap until this run stops.

#### REST (illustrative; OpenAPI updated in implementation PRs)

##### PATCH metalake properties (existing)

Set `gravitino.auto.maintenance.maxInFlightJobs` via existing metalake update API.

##### Policy create/update (existing bodies)

Add optional field:

```json
{
  "content": {
    "timeTrigger": "0 0 2 * * ?",
    "windowDurationMs": 7200000,
    "jobOptions": { }
  }
}
```

Collection-schedule configuration for independent metrics refresh is introduced with the
collection implementation PR (conf and/or API), separate from `timeTrigger`.

### 5.7 User process

1. Admin configures independent metrics collection schedule and metalake max in-flight.
2. Admin creates/updates a Scheduled policy with `timeTrigger` and optional `windowDurationMs`.
3. Collection keeps stored metrics fresh on its own cadence.
4. At maintenance cron fire, TMS ranks tables that already have metrics and attempts submits under
   the cap while the window is open. Tables without metrics wait for a later collection and run.
5. After the window closes or the cap stops this run, remaining tables wait for the next Scheduled
   cron.

### 5.8 Implementation process

```
Spark stats jobs (own schedule, typically per table) ──► table_snapshot_metrics

policy-expand (due)   // db-scheduler fires the run
    │
    ├─► rank candidates from stored metrics (evaluator)  // not enablePriority
    │
    └─► loop highest score first:
          window open? ──no──► stop
          try claim (cap + same-table)? ──no──► stop (wait next cron)
          yes ──► cron-job submit ──► MaintenanceJobManager.submitAndBind
```

Components:

| Component | Change |
| --------- | ------ |
| Metrics collection | Independent-schedule dedicated Spark stats jobs writing stored metrics |
| `CronJobPlanner` / expand planner | Evaluate → sort → claim-one-by-one under cap/window |
| Cap accounting | Admit-time claim against metalake max in-flight |
| Policy content DTOs / OpenAPI | `windowDurationMs` |
| Metalake properties | Cap key documentation + validation |

### 5.9 Backward compatibility

| Area | Impact |
| ---- | ------ |
| Commit / on-write | None |
| Existing Scheduled policies without duration | Ranked submit under cap until drained or capped |
| No cap property | Unlimited in-flight (legacy) |
| In-job trigger gate | Remains as a safety net until server-side evaluation is proven; may later become redundant for cron |

---

## 6. Task Breakdown

### Phase 0 — Spikes

- [ ] Spike cap counter source (`job_run_meta` vs in-flight claims) under multi-node submit
- [ ] Spike dedicated Spark stats job scheduling (per-table submit, coverage order, schedule knobs)

### Phase 1 — Cap and window primitives

- [ ] Add metalake property for `maxInFlightJobs` + validation/docs
- [ ] Implement admit-time claim against metalake max before Scheduled submit
- [ ] Add `windowDurationMs` to policy content (API, DTO, serde, OpenAPI)
- [ ] Enforce window end in Scheduled submit path
- [ ] Unit tests for cap races (two nodes / last slot) and window boundary

### Phase 2 — Ranking and metrics path

- [ ] Implement independent-schedule dedicated Spark stats jobs into stored metrics
- [ ] Server-side trigger/score evaluation from stored metrics
- [ ] Sort candidates (score desc, identifier asc); remove walk-order early truncate for scored types
- [ ] Unit + integration tests for rank→submit ordering and policy isolation (no `enablePriority`)

### Phase 3 — Polish

- [ ] Update `docs/` user docs and TMS design cross-links
- [ ] Validate OpenAPI with `./gradlew :docs:build`

---

## 7. References

1. [Design of Table Maintenance Service in Gravitino](table-maintenance-service-design.md) (Apache
   PR [#13386](https://github.com/apache/gravitino/pull/13386), issue [#13488](https://github.com/apache/gravitino/issues/13488))
2. `IcebergUpdateStatsAndMetricsJob` — `maintenance/jobs/.../iceberg/`
3. `Recommender.recommendForOneStrategy` — `maintenance/optimizer/.../recommender/`
4. `QLExpressionEvaluator` / `TriggerExprEvaluator` — `maintenance/optimizer-api/`
5. `CronJobPlanner` / `MaintenanceCronSubmitPipeline` — `plugins/maintenance/.../scheduler/job/cron/`
6. Amoro self-optimizing / AMS refresh; Floe health + scheduler; OpenHouse Jobs Scheduler / stats jobs
7. Product PRD: Scheduled Table Maintenance 2.0 (R1–R4)
