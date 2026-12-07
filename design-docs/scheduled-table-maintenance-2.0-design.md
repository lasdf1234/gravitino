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
the main server with three db-scheduler pools (`policy-expand` / `cron-job` / `commit-job`), Govern
Policy content for triggers and job options, soft-slot claims in `table_maintenance_action`, and
per-snapshot metrics in `table_snapshot_metrics`.

Concrete problems on the **Scheduled (cron) path** today:

1. Expand / cron walks covered tables in **catalog order** and stops at a batch limit; worst tables
   are not preferred. db-scheduler has no notion of `score-expr`, so it cannot implement
   worst-first by itself (see §4.1).
2. Trigger evaluation happens **after** a Spark maintenance job starts, so healthy tables still
   consume slots. Metrics used for planning are not refreshed on a clear observe/plan path before
   ranking (see §4.2).
3. There is **no metalake-wide cap** on maintenance jobs in flight across servers.
4. There is **no maintenance window**: a Scheduled policy runs until the batch is drained, with no
   wall-clock end tied to `timeTrigger`.

Scheduled Table Maintenance 2.0 still uses db-scheduler to fire each Scheduled policy run on its
cron and to ensure only one node executes that run. Ranking by score happens in that run's
application code. The design also refreshes metrics used for ranking before scoring, adds a
**cluster-wide concurrency cap**, and adds an optional **maintenance window**.

---

## 2. Goals

1. **Refresh metrics before ranking.** Each Scheduled policy run refreshes statistics for its
   covered tables before ranking or submitting maintenance.
2. **Submit worst tables first.** Evaluate `trigger-expr` / `score-expr` on the server from stored
   metrics, then submit in descending score order (tie-break on table identifier), ranked per
   policy so policies do not preempt each other.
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
   cannot express dynamic `score-expr` or keep per-policy ranking isolated (see §4.1).
4. **Enterprise Automate UI and Run-now product paths.** This cut covers open-source configuration
   and Scheduled behavior (metalake property, policy fields, and related REST); Automate UI and
   enterprise Run-now window exceptions are out of scope.
5. **Cancelling in-flight Spark jobs when a window closes.** Only stop new submits; running jobs
   finish normally.
6. **Cross-metalake caps and deferred PRD follow-ons.** The concurrency limit is per metalake only.
   Snapshot-id skip before re-measure, cross-policy merge ranking, fallback sort keys for unscored
   types, and backlog summary APIs are left for later.

---

## 4. Solution Investigations

### 4.1 Worst-first: why today's db-scheduler is not enough

Worst-first means: when a Scheduled policy is due, evaluate that policy's `score-expr` on its
candidate tables, sort descending, and submit maintenance from the highest score until the
maintenance window ends or the concurrency limit is hit. Different policies must not share one
global score/priority queue.

| Approach | What it does | Why it fails or fits | Decision |
| -------- | ------------ | -------------------- | -------- |
| Keep walk-order + batch limit (today) | Expand truncates in catalog order; cron pool picks by due time | No score; cannot tell which tables should be maintained first | Rejected for ranking |
| db-scheduler `enablePriority` | Due tasks fetched `order by priority desc, execution_time asc` | `priority` is a static `SMALLINT`, not dynamic `score-expr`; **different policies share one pool and preempt each other** | Rejected |
| New cluster-wide “score scheduler” | A global ordered queue across nodes | Overkill for ranking; couples policies together | Rejected |
| **Rank in the policy run's application code; db-scheduler only fires the run** | Cron fires this policy's run (only one node executes it); application code reads metrics, scores, sorts, and submits | Keeps policies isolated; peers also plan then dispatch (see table below) | **Chosen direction** |

**Industry vs Gravitino (ranking / scheduling role):**

| System | Who decides order / priority? | Who only fires or dispatches work? | Policy (or table-group) isolation |
| ------ | ----------------------------- | ---------------------------------- | --------------------------------- |
| **Amoro** | AMS plans pending optimizing work from table runtime / metrics | Optimizers execute planned work | Planning is per-table runtime under AMS, not a shared Spark due-queue priority |
| **Floe** | Scheduler / planner computes maintenance debt score and prioritizes under budgets | Spark or Trino executes selected ops | Prioritization is in the Floe control plane, not the engine queue |
| **OpenHouse** | Jobs Scheduler / optimizer analyzer–scheduler select what runs | Spark apps execute job types | Control plane iterates tables/policies; execution is downstream |
| **Gravitino today** | Effectively catalog walk order + due time | db-scheduler pools | No per-policy score order |
| **Gravitino 2.0 (intended)** | **Application code in the Scheduled policy run** evaluates `score-expr` and sorts | **db-scheduler** still fires the run and runs submit tasks | **Per policy**; scores never mixed across policies via scheduler priority |

**Conclusion:** db-scheduler continues to fire Scheduled policy runs on cron. Worst-first is **not**
a new cluster scheduling product, and **not** `enablePriority`. It is ranking in that policy run's
application code before submit.

### 4.2 Metrics refresh for ranking: open choice (must be argued)

Ranking on the server needs fresh enough metrics. Measuring only inside each maintenance Spark job
is too late (slots already consumed). Two leading shapes still need review:

| Option | Idea | Main risk |
| ------ | ---- | --------- |
| **A. Large Spark collector when the policy run starts** | One (or few) multi-table Spark stats job(s) first; then score and submit maintenance | With many tables on one policy the collector runs long, delays or starves maintenance, and often competes for the same cluster capacity / in-flight budget |
| **B. Independent process / control-plane scan** | Separate observe/plan path (metadata or dedicated scanner) keeps metrics warm; maintenance Spark only executes | Integration with TMS/Job framework, freshness SLOs, and operational cost must be designed |

**Industry vs Gravitino (observe / metrics vs execute):**

| System | Observe / metrics for planning | Execute maintenance | Notes |
| ------ | ------------------------------ | ------------------- | ----- |
| **Amoro** | **AMS** `TableRuntimeRefreshExecutor` periodically loads Iceberg metadata and evaluates pending input / table summary (control-plane refresh, not “inside rewrite Spark”) | Optimizer / execution workers | Classic split: control plane observes, workers execute |
| **Floe** | **Floe process** health assessment (`metadata` / `scan` / `sample`) on a schedule | Spark or Trino for rewrite / expire / orphan | Health and debt score live outside the engine job |
| **OpenHouse** | **Jobs Scheduler** (and optimizer analyzer path) plus dedicated **stats Spark apps** when needed | Per-type maintenance Spark jobs | Observe can be scheduler-side and/or a **separate** stats job — still not folded only into expire/compact |
| **Gravitino today** | Metrics written from jobs; cron path does not plan from them | Maintenance Spark jobs | Trigger often inside the job after submit |
| **Gravitino 2.0** | **TBD — Option A or B (or a staged mix)** | Maintenance Spark jobs under cap + window | Must not block maintenance behind an unbounded per-policy Spark refresh without an explicit trade-off |

**Gravitino intent (not locked):**

1. Do **not** keep “measure only after maintenance Spark has started” as the planning path.
2. Prefer separating **observe/plan** from **execute**, in line with Amoro / Floe / OpenHouse.
3. Before implementation, pick Option A, Option B, or a phased mix (for example metadata-first with
   Spark stats as fallback) with explicit answers to: table scale per policy, latency before first
   maintenance submit, interaction with the cluster cap, and ops complexity.

Snapshot expiration and orphan file removal can continue to skip score-oriented refresh and run when
due, as today.

### 4.3 Where to evaluate trigger and score

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Keep evaluation inside Spark (today) | No control-plane change | Slot wasted on non-candidates; no score order | Rejected |
| **Evaluate on the server from stored metrics** | Reuses evaluator + metrics table; ranks before submit | Needs a defined refresh path (§4.2) | **Chosen** |
| Call optimizer CLI / Recommender process out-of-band | Reuses `recommendForOneStrategy` verbatim | Extra process; duplicates TMS scheduling | Rejected |

**Chosen:** evaluate in the expand/cron planner with stored metrics and the same
`QLExpressionEvaluator` rules the optimizer uses. Sort descending by score; drop negatives. Do not
host a separate optimizer process only for ranking.

### 4.4 Cluster-wide concurrency cap

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Leader-elected scheduler + in-memory counter | Simple on one node | Needs lease; split-brain risk | Rejected |
| Separate slot-counter table | Explicit | Dual write with claims; drift on crash | Rejected |
| **Count live in-flight work under a metalake-safe check** | Multi-node without a ranking lease; aligns with “hit the cap, wait for the next cron” | Must define the source of truth (`table_maintenance_action` claims and/or `job_run_meta`) | **Chosen direction** |

**Chosen direction:** before submit, ensure live maintenance work in the metalake is below the cap.
No cluster-wide lease for ranking. When the cap is reached, **stop submitting new jobs in this
run**; remaining candidates wait for the next Scheduled cron (re-measure and rescore then). Exact
counter (`job_run_meta` vs in-flight claims) is fixed in the implementing PR after a short spike.

### 4.5 Maintenance window representation

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Global gravitino.conf window | One knob | Cannot differ per policy | Rejected |
| **Duration on Scheduled policy content (chosen)** | Start already = `timeTrigger`; per-policy control | Per-policy validation | **Chosen** |
| Separate calendar entity | Flexible recurrence exceptions | New store; overkill for 2.0 | Rejected |

**Chosen:** add optional `windowDurationMs` next to `timeTrigger` on policy execution content.
Window open = from cron fire time until `fire + duration`. Absent duration means keep submitting
the ranked list under the cap only (or until the cap stops this run).

---

## 5. Proposal

### 5.0 Requirement map

| Id | Requirement | Remaining work |
| -- | ----------- | -------------- |
| R1 | Server-side trigger/score from stored metrics; metrics refresh path per §4.2 | Wire evaluation; choose and implement refresh shape |
| R2 | Enumerate candidates, score, submit highest first **per policy** | Remove walk-order early truncate; sort in application code before submit |
| R3 | Metalake max in-flight; stop when full; leftovers wait for the next cron | Property + multi-node-safe count; no resume-when-a-slot-frees in the same run |
| R4 | Optional window = `timeTrigger` + duration; close → stop submit, do not cancel running | New content field + gate before each submit |

### 5.1 Scheduled policy run lifecycle

```
  timeTrigger fires (policy-expand due)
           │
           ▼
  ┌─────────────────────────────┐
  │ Build covered table set     │  NearestPolicyTableEnumerator (no early walk-limit for ranking)
  └─────────────┬───────────────┘
                │
                ▼
  ┌─────────────────────────────┐
  │ Ensure metrics for ranking  │  Shape TBD: Spark collector and/or control-plane scan (§4.2)
  │ (skip for expiry / orphan)  │
  └─────────────┬───────────────┘
                │
                ▼
  ┌─────────────────────────────┐
  │ Evaluate trigger + score    │  QLExpressionEvaluator on stored metrics (R1)
  │ Drop false / negative       │
  │ Sort desc score, tie id     │  (R2); per policy — not via enablePriority
  └─────────────┬───────────────┘
                │
                ▼
  ┌─────────────────────────────┐
  │ Submit loop                 │
  │  - window still open? (R4)  │
  │  - cluster slots free? (R3) │
  │  - table not occupied?      │
  │  - claim + submit cron-job  │
  │  - else stop (wait next cron)│
  └─────────────────────────────┘
```

db-scheduler still owns **when** the Scheduled policy run starts and that only one node executes
it. Ranking and submit order are ordinary application code. Different policies' runs may execute on
different nodes at the same time; they share only the metalake cap, not a global priority queue.

### 5.2 Metrics for ranking (R1) — pending §4.2 decision

Whatever option is chosen must:

- Persist (or update) metrics the planner can read before score evaluation.
- Avoid making “trigger only inside the maintenance Spark job” the primary Scheduled planning path.
- Document interaction with the cluster cap (a long Spark collector must not silently starve
  maintenance without an explicit policy).

If Option A (multi-table Spark collector) is selected, extend
`IcebergUpdateStatsAndMetricsJob` (or a thin wrapper) to accept a table list, continue on per-table
errors, and complete before rank-and-submit for that run. If Option B is selected, define the
scanner ownership, schedule, and write path into `table_snapshot_metrics` (or successor storage).

### 5.3 Ranking (R1 + R2)

Reuse optimizer semantics in the Scheduled policy run:

1. Load metrics for `(table, policy)`.
2. Evaluate `trigger-expr` → boolean; false → drop.
3. Evaluate `score-expr` → long; negative → drop.
4. Sort by score descending; tie-break `NameIdentifier` string ascending.

The planner works one policy at a time; scores are never compared across policies through the
scheduler queue.

### 5.4 Cluster-wide concurrency cap (R3)

#### Storage

Metalake property (preferred over a new table so REST already supports set/unset):

| Property | Type | Required | Description |
| -------- | ---- | -------- | ----------- |
| `gravitino.auto.maintenance.maxInFlightJobs` | int | no | Max live maintenance jobs in the metalake; unset or ≤0 means "unlimited" (legacy behavior) |

Exact key and counter implementation are finalized in the implementing PR.

#### Behavior

Before each maintenance submit, if live work `>= cap`, **stop submitting in this run**. Do not
require resume-when-a-slot-frees in the same run; the next `timeTrigger` builds a fresh covered set
and ranks again. Same-table mutual exclusion remains as today.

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

**New behavior:** optional property (see §5.4). Servers enforce on Scheduled submits that share the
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

### 5.7 User process

1. Admin sets metalake max in-flight via metalake properties API (or conf/docs equivalent).
2. Admin creates/updates a Scheduled policy with `timeTrigger` and optional `windowDurationMs`.
3. At cron fire, TMS runs the Scheduled policy: ensure metrics (§4.2), rank tables, submit under the
   cap while the window is open.
4. After the window closes or the cap stops this run, remaining tables wait for the next Scheduled
   cron.

### 5.8 Implementation process

```
policy-expand (due)   // db-scheduler fires the run
    │
    ├─► ensure metrics for ranking  // Spark collector and/or control-plane scan (§4.2)
    │
    ├─► rank candidates in application code (evaluator)  // not enablePriority
    │
    └─► loop:
          window open? ──no──► stop
          cap free + table free? ──no──► stop (wait next cron)
          yes ──► soft-slot claim ──► cron-job submit ──► MaintenanceJobManager.submitAndBind
```

Components:

| Component | Change |
| --------- | ------ |
| Metrics refresh path | Implement chosen Option A and/or B from §4.2 |
| `CronJobPlanner` / expand planner | Evaluate → sort → submit under cap/window |
| Cap accounting | Metalake-safe live-job count before submit |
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

### Phase 0 — Lock open design points

- [ ] Document final choice for metrics refresh (Option A / B / phased mix) with scale and cap impact
- [ ] Spike cap counter source (`job_run_meta` vs in-flight claims) under multi-node submit

### Phase 1 — Cap and window primitives

- [ ] Add metalake property for `maxInFlightJobs` + validation/docs
- [ ] Implement metalake-scoped live-work check before Scheduled submit
- [ ] Add `windowDurationMs` to policy content (API, DTO, serde, OpenAPI)
- [ ] Enforce window end in Scheduled submit path
- [ ] Unit tests for cap races (two nodes / last slot) and window boundary

### Phase 2 — Ranking and metrics path

- [ ] Implement chosen metrics refresh path from §4.2
- [ ] Server-side trigger/score evaluation from stored metrics
- [ ] Sort candidates (score desc, identifier asc); remove walk-order early truncate for scored types
- [ ] Unit + integration tests for rank→submit ordering and policy isolation (no cross-policy preempt)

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
