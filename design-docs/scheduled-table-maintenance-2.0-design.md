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
3. There is **no metalake-wide cap** on maintenance jobs in flight across servers (only per-server
   thread pools and per-table soft slots).
4. There is **no maintenance window**: a Scheduled policy runs until the batch is drained, with no
   wall-clock end tied to `timeTrigger`.

Scheduled Table Maintenance 2.0 keeps db-scheduler as the pass clock, moves ranking into per-policy
pass logic, adds a **cluster-wide concurrency cap** and an optional **maintenance window**, and
leaves the metrics-refresh shape as an open design choice that must be argued against industry
practice.

Scope of this design is the open-source Scheduled path only: **R1–R4** below.

---

## 2. Goals

1. **R1 — Metrics then rank.** Each Scheduled pass for a scored policy type ranks from stored
   metrics using control-plane `trigger-expr` / `score-expr` evaluation; a false trigger or negative
   score drops the table for that pass. How those metrics are refreshed (large Spark collector vs
   independent / control-plane scan) is decided in §4.2.
2. **R2 — Worst-first submit.** After evaluation, submit candidates in descending score order
   (tie-break on table identifier), ranked **per policy** so policies do not preempt each other.
3. **R3 — Cluster-wide cap.** Administrators set a metalake maximum on maintenance jobs in flight;
   every server enforces the same cap (no leader). When the cap is hit, stop submitting; what is
   left waits for the next pass.
4. **R4 — Maintenance window.** A Scheduled policy may set start (`timeTrigger`) plus an optional
   duration; while open, submit in score order under the cap; when the window closes, stop new
   submits and let running jobs finish.

---

## 3. Non-Goals

1. **Rewriting TMS deployment.** Stay on the in-process plugin and three db-scheduler pools — no
   new daemon solely to replace db-scheduler as the pass clock.
2. **Changing commit / on-write behavior.** Commit-triggered mode still measures inside the job and
   does no ranking; soft-slot / `minIntervalMs` semantics for commit-trigger stay as today.
3. **Re-implementing already-working gates.** Same-table mutual exclusion, snapshot-expiry / orphan
   “always due” trigger gates, and nearest-policy resolution stay as they are; this design only
   consumes them.
4. **Enterprise Automate UI and Run-now product paths.** Cap and window are exposed via metalake
   properties and policy content / REST used by open-source clients; Automate drawer/page work and
   enterprise Run-now window exceptions are out of scope here.
5. **Cancelling in-flight Spark jobs** when a window closes.
6. **Cross-metalake global caps.** Cap is per metalake only.
7. **Deferred PRD follow-ons.** Snapshot-id skip before re-measure, cross-policy merge ranking,
   fallback sort keys for unscored types, and pass backlog summary APIs are not part of this cut.
8. **Implementing worst-first via db-scheduler `enablePriority`.** Rejected in §4.1.

---

## 4. Solution Investigations

### 4.1 Worst-first: why today's db-scheduler is not enough

Worst-first means: in one Scheduled **policy pass**, evaluate that policy's `score-expr` on its
candidates, sort descending, and submit from the top until the window or cap stops the pass.
Different policies must not share one global score/priority queue.

| Approach | What it does | Why it fails or fits | Decision |
| -------- | ------------ | -------------------- | -------- |
| Keep walk-order + batch limit (today) | Expand truncates in catalog order; cron pool picks by due time | No score; healthy/worst tables not distinguished | Rejected for ranking |
| db-scheduler `enablePriority` | Due tasks fetched `order by priority desc, execution_time asc` | `priority` is a static `SMALLINT`, not dynamic `score-expr`; **all policies share one pool queue and preempt each other** | Rejected |
| New cluster-wide “score scheduler” / lease | Global ordered queue across nodes | Overkill for ranking; couples policies; duplicates pass clock | Rejected |
| **Per-policy pass code ranks, db-scheduler stays the clock** | Clock fires one pass per policy (single-node ownership of that pass); pass refreshes/reads metrics, scores, sorts, submits | Matches isolation; peers also plan then dispatch (see table below) | **Chosen direction** |

**Industry vs Gravitino (ranking / scheduling role):**

| System | Who decides order / priority? | Who is only the clock / dispatcher? | Policy (or table-group) isolation |
| ------ | ----------------------------- | ----------------------------------- | --------------------------------- |
| **Amoro** | AMS plans pending optimizing work from table runtime / metrics | Optimizers execute planned work | Planning is per-table runtime under AMS, not a shared Spark due-queue priority |
| **Floe** | Scheduler / planner computes maintenance debt score and prioritizes under budgets | Spark or Trino executes selected ops | Prioritization is in the Floe control plane, not the engine queue |
| **OpenHouse** | Jobs Scheduler / optimizer analyzer–scheduler select what runs | Spark apps execute job types | Control plane iterates tables/policies; execution is downstream |
| **Gravitino today** | Effectively catalog walk order + due time | db-scheduler pools | No per-policy score order |
| **Gravitino 2.0 (intended)** | **Ordinary code in the Scheduled pass** evaluates `score-expr` and sorts | **db-scheduler** still fires the pass and runs submit tasks | **Per-policy pass**; scores never mixed across policies via scheduler priority |

**Conclusion:** db-scheduler remains the clock. Worst-first is **not** a new cluster scheduling
product, and **not** `enablePriority`. It is pass-local ranking before submit.

### 4.2 Metrics refresh for ranking: open choice (must be argued)

Ranking on the control plane needs fresh enough metrics. Measuring only inside each maintenance
Spark job is too late (slots already consumed). Two leading shapes still need review:

| Option | Idea | Main risk |
| ------ | ---- | --------- |
| **A. Large Spark collector in the pass** | One (or few) multi-table Spark stats job(s) at pass start; then score and submit maintenance | With many tables on one policy the collector runs long, delays or starves maintenance, and often competes for the same cluster capacity / in-flight budget |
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
| **Evaluate on control plane from stored metrics** | Reuses evaluator + metrics table; ranks before submit | Needs a defined refresh path (§4.2) | **Chosen** |
| Call optimizer CLI / Recommender process out-of-band | Reuses `recommendForOneStrategy` verbatim | Extra process; duplicates TMS scheduling | Rejected |

**Chosen:** evaluate in the expand/cron planner (pass task) with stored metrics and the same
`QLExpressionEvaluator` rules the optimizer uses. Sort descending by score; drop negatives. Do not
host a separate optimizer process only for ranking.

### 4.4 Cluster-wide concurrency cap

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Leader-elected scheduler + in-memory counter | Simple on one node | Needs lease; split-brain risk | Rejected |
| Separate slot-counter table | Explicit | Dual write with claims; drift on crash | Rejected |
| **Count live in-flight work under a metalake-safe check** | Multi-node without a ranking lease; aligns with “cap then next pass” | Must define the source of truth (`table_maintenance_action` claims and/or `job_run_meta`) | **Chosen direction** |

**Chosen direction:** before submit, ensure live maintenance work in the metalake is below the cap.
No cluster-wide lease for ranking. When the cap is reached, **stop submitting for this pass**;
remaining candidates wait for the next Scheduled pass (re-measure/rescore then). Exact counter
(`job_run_meta` vs in-flight claims) is fixed in the implementing PR after a short spike.

### 4.5 Maintenance window representation

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Global gravitino.conf window | One knob | Cannot differ per policy | Rejected |
| **Duration on Scheduled policy content (chosen)** | Start already = `timeTrigger`; per-policy control | Per-policy validation | **Chosen** |
| Separate calendar entity | Flexible recurrence exceptions | New store; overkill for 2.0 | Rejected |

**Chosen:** add optional `windowDurationMs` next to `timeTrigger` on policy execution content.
Window open = from cron fire time until `fire + duration`. Absent duration means drain the ranked
pass under the cap only (or until the cap stops the pass).

---

## 5. Proposal

### 5.0 Requirement map

| Id | Requirement | Remaining work |
| -- | ----------- | -------------- |
| R1 | Control-plane trigger/score from stored metrics; metrics refresh path per §4.2 | Wire evaluation; choose and implement refresh shape |
| R2 | Enumerate candidates, score, submit highest first **per policy** | Remove walk-order early truncate; sort in pass before submit |
| R3 | Metalake max in-flight; stop when full; leftovers next pass | Property + multi-node-safe count; no mid-pass resume requirement |
| R4 | Optional window = `timeTrigger` + duration; close → stop submit, do not cancel running | New content field + gate before each submit |

### 5.1 Pass lifecycle (Scheduled)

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
  │  - else end pass (next cron)│
  └─────────────────────────────┘
```

db-scheduler still owns **when** the pass runs and that only one node runs a given pass. Ranking and
submit order are ordinary pass logic. Different policies’ passes may run on different nodes at the
same time; they share only the metalake cap, not a global priority queue.

### 5.2 Metrics for ranking (R1) — pending §4.2 decision

Whatever option is chosen must:

- Persist (or update) metrics the planner can read before score evaluation.
- Avoid making “trigger only inside the maintenance Spark job” the primary Scheduled planning path.
- Document interaction with the cluster cap (a long Spark collector must not silently starve
  maintenance without an explicit policy).

If Option A (multi-table Spark collector) is selected, extend
`IcebergUpdateStatsAndMetricsJob` (or a thin wrapper) to accept a table list, continue on per-table
errors, and complete before rank-and-submit for that pass. If Option B is selected, define the
scanner ownership, schedule, and write path into `table_snapshot_metrics` (or successor storage).

### 5.3 Ranking (R1 + R2)

Reuse optimizer semantics in the pass:

1. Load metrics for `(table, policy)`.
2. Evaluate `trigger-expr` → boolean; false → drop.
3. Evaluate `score-expr` → long; negative → drop.
4. Sort by score descending; tie-break `NameIdentifier` string ascending.

Planner works one policy at a time; scores are never compared across policies through the scheduler
queue.

### 5.4 Cluster-wide concurrency cap (R3)

#### Storage

Metalake property (preferred over a new table so REST already supports set/unset):

| Property | Type | Required | Description |
| -------- | ---- | -------- | ----------- |
| `gravitino.auto.maintenance.maxInFlightJobs` | int | no | Max live maintenance jobs in the metalake; unset or ≤0 means "unlimited" (legacy behavior) |

Exact key and counter implementation are finalized in the implementing PR.

#### Behavior

Before each maintenance submit, if live work `>= cap`, **stop this pass**. Do not require mid-pass
resume-when-a-slot-frees; the next `timeTrigger` builds a fresh covered set and ranks again.
Same-table mutual exclusion remains as today.

### 5.5 Maintenance window (R4)

#### Policy content

Extend Scheduled execution content:

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `timeTrigger` | string | yes for Scheduled | Existing cron (window **start**) |
| `windowDurationMs` | long | no | Window length from fire time; omit = drain under cap only |

Validation: if set, `windowDurationMs > 0`. Mutually exclusive rules with `commitTrigger` unchanged.

#### Enforcement

Before each candidate submit, compute `windowEnd = passFireTime + windowDurationMs` (when duration
present). If `now >= windowEnd`, stop submitting for this pass; do not cancel running jobs.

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

**Migration:** existing policies omit the field → drain under the cap until the pass stops.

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
3. At cron fire, TMS runs the policy pass: ensure metrics (§4.2), rank tables, submit under the cap
   while the window is open.
4. After the window closes or the cap stops the pass, remaining tables wait for the next scheduled
   pass.

### 5.8 Implementation process

```
policy-expand (due)   // db-scheduler clock
    │
    ├─► ensure metrics for ranking  // Spark collector and/or control-plane scan (§4.2)
    │
    ├─► rank candidates in pass code (evaluator)  // not enablePriority
    │
    └─► loop:
          window open? ──no──► end pass
          cap free + table free? ──no──► end pass (next cron)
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
| Existing Scheduled policies without duration | Ranked pass under cap until drained or capped |
| No cap property | Unlimited in-flight (legacy) |
| In-job trigger gate | Remains as a safety net until control-plane evaluation is proven; may later become redundant for cron |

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
- [ ] Control-plane trigger/score evaluation from stored metrics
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
7. Product PRD: Scheduled Table Maintenance 2.0 (open-source cut: R1–R4)
