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

The **Scheduled (cron) path** still plans poorly relative to what the product already stores:

| Building block | Where today | Used by cron path? |
| -------------- | ----------- | ------------------ |
| Per-table statistics job | `IcebergUpdateStatsAndMetricsJob` | No — jobs measure inside Spark after submit |
| `trigger-expr` / `score-expr` + `QLExpressionEvaluator` | policy content + optimizer-api | Trigger only, **inside** the Spark job |
| Score-ordered recommendation | `Recommender.recommendForOneStrategy` | Optimizer CLI only |
| Stored metrics + snapshot id | `table_snapshot_metrics` | Written by jobs; not read to plan a pass |
| In-flight claim (multi-node safe) | `tryAcquireInFlight` | Soft-slot / same-table only — **no cluster cap** |
| Cron start (`timeTrigger`) | policy content | Yes — no duration / window end |

Concrete problems today:

1. Expand / cron walks covered tables in **catalog order** and stops at a batch limit; worst tables
   are not preferred.
2. Trigger evaluation happens **after** a Spark job starts, so healthy tables still consume slots.
3. There is **no metalake-wide cap** on maintenance jobs in flight across servers (only per-server
   thread pools and per-table soft slots).
4. There is **no maintenance window**: a Scheduled policy runs until the batch is drained, with no
   wall-clock end tied to `timeTrigger`.

Scheduled Table Maintenance 2.0 wires the cron planner to existing statistics, expression
evaluation, and claims, and adds two new controls: a **cluster-wide concurrency cap** and an
optional **maintenance window**.

Scope of this design is the open-source Scheduled path only: **R1–R4** below.

---

## 2. Goals

1. **R1 — Refresh then rank.** Each Scheduled pass for a scored policy type first refreshes
   covered-table statistics in **one** multi-table Spark job, then evaluates `trigger-expr` /
   `score-expr` on the control plane from stored metrics; a false trigger or negative score drops
   the table for that pass.
2. **R2 — Worst-first submit.** After evaluation, submit candidates in descending score order
   (tie-break on table identifier), ranked per policy type.
3. **R3 — Cluster-wide cap.** Administrators set a metalake maximum on maintenance jobs in flight;
   every server enforces the same cap by counting live in-flight claims (no leader); when full,
   stop submitting and resume from the ranked list as slots free.
4. **R4 — Maintenance window.** A Scheduled policy may set start (`timeTrigger`) plus an optional
   duration; while open, submit in score order under the cap; when the window closes, stop new
   submits and let running jobs finish.

---

## 3. Non-Goals

1. **Rewriting TMS deployment.** Stay on the in-process plugin and three db-scheduler pools — no
   new daemon or aux port.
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

---

## 4. Solution Investigations

### 4.1 Where to evaluate trigger and score

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Keep evaluation inside Spark (today) | No control-plane change | Slot wasted on non-candidates; no score order | Rejected |
| **Evaluate on control plane from stored metrics (chosen)** | Reuses evaluator + metrics table; ranks before submit | Needs a pass-start refresh | **Chosen** |
| Call optimizer CLI / Recommender process out-of-band | Reuses `recommendForOneStrategy` verbatim | Extra process; duplicates TMS scheduling | Rejected |

**Chosen:** move trigger/score evaluation to the expand/cron planner using stored metrics and the
same `QLExpressionEvaluator` rules the optimizer uses. Reuse Recommender sort semantics
(descending score, drop negatives) without hosting a separate optimizer process.

### 4.2 Multi-table statistics refresh

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| One Spark job per table (today's stats job shape) | Minimal job change | N job starts per pass; blows the new cap | Rejected |
| **One Spark job, loop tables in one session (chosen)** | One slot for the whole refresh; reuses per-table method | Needs list-of-tables input | **Chosen** |
| Measure only on the Gravitino server (no Spark) | No Spark cost | Duplicates Iceberg file scanning; wrong place for large tables | Rejected |

**Chosen:** extend `IcebergUpdateStatsAndMetricsJob` (or a thin wrapper template) to accept a list of
tables and run the existing per-table measurement in one Spark session. Persist into
`table_snapshot_metrics` as today. Snapshot expiration and orphan file removal skip this refresh
and remain “run when due.”

### 4.3 Cluster-wide concurrency cap

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Leader-elected scheduler + in-memory counter | Simple on one node | Needs lease; split-brain risk | Rejected |
| Separate slot-counter table | Explicit | Dual write with claims; drift on crash | Rejected |
| **Count live in-flight claims under metalake row lock (chosen)** | Reuses `table_maintenance_action`; expired claim frees a slot | Must lock metalake for check-and-claim | **Chosen** |

**Chosen:** before claiming a table, count the metalake's live in-flight rows (`finished_at IS NULL`
and not past claim timeout). Claim only if `count < cap`. Lock the metalake metadata row (or a
dedicated metalake maintenance lock row) for the check so two servers cannot take the last slot.
No separate counter: a crashed server's slot frees when the existing claim timeout expires.

### 4.4 Maintenance window representation

| Approach | Pros | Cons | Decision |
| -------- | ---- | ---- | -------- |
| Global gravitino.conf window | One knob | Cannot differ per policy | Rejected |
| **Duration on Scheduled policy content (chosen)** | Start already = `timeTrigger`; per-policy control | Per-policy validation | **Chosen** |
| Separate calendar entity | Flexible recurrence exceptions | New store; overkill for 2.0 | Rejected |

**Chosen:** add optional `windowDurationMs` next to `timeTrigger` on policy execution content.
Window open = from cron fire time until `fire + duration`. Absent duration means drain the ranked
pass under the cap only.

---

## 5. Proposal

### 5.0 Requirement map

| Id | Requirement | Remaining work |
| -- | ----------- | -------------- |
| R1 | Pass starts with one multi-table stats refresh, then control-plane trigger/score filter | Wire refresh job + planner evaluation |
| R2 | Enumerate all candidates, score, submit highest first (per policy type) | Remove walk-order early truncate; sort before submit |
| R3 | Metalake max in-flight; multi-server claim count; resume ranked list when a slot frees | New property + check-and-claim + pass cursor |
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
  │ Stats refresh Spark job?    │  Skip for snapshot-expiry / orphan
  │ one job, many tables (R1)   │
  └─────────────┬───────────────┘
                │ on complete
                ▼
  ┌─────────────────────────────┐
  │ Evaluate trigger + score    │  QLExpressionEvaluator on stored metrics (R1)
  │ Drop false / negative       │
  │ Sort desc score, tie id     │  (R2); per policy type
  └─────────────┬───────────────┘
                │
                ▼
  ┌─────────────────────────────┐
  │ Submit loop                 │
  │  - window still open? (R4)  │
  │  - cluster slots free? (R3) │
  │  - table not occupied?      │
  │  - claim + submit cron-job  │
  └─────────────────────────────┘
```

Expand no longer truncates to walk order before scoring. It may still **submit** gradually under the
cap and window; the ranked list for the pass is retained in scheduler `task_data` (or an equivalent
pass-state payload on the expand row) so R3 can resume when a slot frees without re-walking.

Tables not reached before the window closes need no saved carry-over checkpoint: the next
`timeTrigger` builds a fresh covered set, refreshes, and ranks again.

### 5.2 Statistics refresh job (R1)

**Behavior:**

- Input: metalake, catalog, list of `{schema, table}` (or table ids resolved at submit).
- Runs existing per-table measurement from `IcebergUpdateStatsAndMetricsJob` in one Spark session.
- On per-table failure: log and continue.
- Writes `table_snapshot_metrics` keyed by `(table_id, policy_id, snapshot_id)` as today.
- Counts against the cluster cap like any other maintenance job (uses a dedicated soft-slot policy
  id or a well-known refresh claim key — implementation picks one approach and documents it in the
  PR; refresh must not bypass the cap).

**Control plane:** expand schedules the refresh as a one-shot job (cron pool or a dedicated instance
id prefix such as `stats-refresh:…`). Cron submit for maintenance actions waits until refresh for
that pass reaches a terminal success (partial table failures still count as pass success if the job
completes).

### 5.3 Ranking (R1 + R2)

Reuse optimizer semantics:

1. Load metrics for `(table, policy)`.
2. Evaluate `trigger-expr` → boolean; false → drop.
3. Evaluate `score-expr` → long; negative → drop.
4. Sort by score descending; tie-break `NameIdentifier` string ascending.

Planner continues one policy (and thus one type) at a time; scores are never compared across
compaction vs manifest vs expiry.

### 5.4 Cluster-wide concurrency cap (R3)

#### Storage

Metalake property (preferred over a new table so REST already supports set/unset):

| Property | Type | Required | Description |
| -------- | ---- | -------- | ----------- |
| `gravitino.auto.maintenance.maxInFlightJobs` | int | no | Max live maintenance jobs in the metalake; unset or ≤0 means "unlimited" (legacy behavior) |

Exact key is finalized in OpenAPI / conf docs in the implementing PR.

#### Claim algorithm

```
begin transaction
  lock metalake maintenance gate (SELECT … FOR UPDATE on metalake row or lock row)
  live = count(in-flight claims in metalake where not timed out)
  if live >= cap: rollback; defer candidate
  else insert soft-slot claim for (table_id, policy_id); commit
submit Spark job and bind job_id as today
```

When a job finishes, `finished_at` is set and the claim stops counting. Expired unbound claims stop
counting after the existing timeout — no separate reaper for the cap.

#### Resume

Expand/pass state keeps the ordered candidate list and cursor. When a submit is deferred for cap,
the expand row (or a follow-up one-shot) is rescheduled shortly; next pick submits the next
unsubmitted candidate if a slot exists and the window is open.

### 5.5 Maintenance window (R4)

#### Policy content

Extend Scheduled execution content:

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `timeTrigger` | string | yes for Scheduled | Existing cron (window **start**) |
| `windowDurationMs` | long | no | Window length from fire time; omit = drain pass under cap only |

Validation: if set, `windowDurationMs > 0`. Mutually exclusive rules with `commitTrigger` unchanged.

#### Enforcement

Before each candidate submit, compute `windowEnd = passFireTime + windowDurationMs` (when duration
present). If `now >= windowEnd`, stop submitting for this pass; do not cancel running jobs.

### 5.6 API changes

#### Metalake property for cap

**Old behavior:** no metalake-level maintenance concurrency limit.

**New behavior:** optional property (see §5.4). Servers enforce on Scheduled (and other maintenance)
submits that share the claim path.

**Migration:** unset property → unlimited (current behavior).

#### Policy content duration

**Old behavior:** Scheduled policies only have `timeTrigger`.

**New behavior:** optional `windowDurationMs` on Iceberg maintenance policy contents that support
Scheduled mode.

**Migration:** existing policies omit the field → drain the ranked pass under the cap.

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
3. At cron fire, TMS expands the policy, runs the multi-table stats refresh (if required), ranks
   tables, and submits under the cap while the window is open.
4. After the window closes, remaining tables wait for the next scheduled pass (no manual
   checkpoint).

### 5.8 Implementation process

```
policy-expand (due)
    │
    ├─► submit stats-refresh Spark job ──► persist table_snapshot_metrics
    │
    ├─► rank candidates (evaluator)
    │
    └─► loop:
          window open? ──no──► end pass
          cap free + table free? ──no──► reschedule expand/cursor soon
          yes ──► soft-slot claim ──► cron-job submit ──► MaintenanceJobManager.submitAndBind
```

Components:

| Component | Change |
| --------- | ------ |
| `IcebergUpdateStatsAndMetricsJob` | Accept table list; loop; continue on error |
| `CronJobPlanner` / expand planner | Refresh → evaluate → sort → cursor under cap/window |
| `MaintenanceCronSubmitPipeline` | Cluster cap check before claim; window gated in planner |
| `TableMaintenanceActionMetaService` | Count live claims by metalake; lock for check-and-claim |
| Policy content DTOs / OpenAPI | `windowDurationMs` |
| Metalake properties | Cap key documentation + validation |

### 5.9 Backward compatibility

| Area | Impact |
| ---- | ------ |
| Commit / on-write | None |
| Existing Scheduled policies without duration | Drain full ranked pass (may submit more than today's walk batch once ranking lands) |
| No cap property | Unlimited in-flight (legacy) |
| In-job trigger gate | Remains as a safety net until control-plane evaluation is proven; may later become redundant for cron |

---

## 6. Acceptance criteria

1. With 200 covered tables and cap `5`, never more than 5 maintenance jobs in flight across a
   3-server cluster.
2. With known statistics, jobs submit in descending score order for each policy type.
3. When a window closes mid-pass, no new jobs submit; running jobs complete; next pass re-ranks
   remaining work.
4. Statistics refresh for a pass runs as **one** Spark job regardless of table count.
5. On-write mode behavior is unchanged.

---

## 7. Task Breakdown

### Phase 1 — Cap and window primitives

- [ ] Add metalake property for `maxInFlightJobs` + validation/docs
- [ ] Implement metalake-scoped live-claim count + check-and-claim under row lock
- [ ] Add `windowDurationMs` to policy content (API, DTO, serde, OpenAPI)
- [ ] Enforce window end in Scheduled submit path
- [ ] Unit tests for cap races (two nodes / last slot) and window boundary

### Phase 2 — Refresh and ranking

- [ ] Extend stats job to multi-table list in one Spark session (continue on per-table error)
- [ ] Wire expand/cron: schedule refresh then wait before ranking
- [ ] Control-plane trigger/score evaluation from `table_snapshot_metrics`
- [ ] Sort candidates (score desc, identifier asc); remove walk-order early truncate for scored types
- [ ] Unit + integration tests for refresh→rank→submit ordering

### Phase 3 — Pass resume and polish

- [ ] Persist pass candidate cursor for cap deferral (R3)
- [ ] Share cap helper across Scheduled submit paths that must honor the metalake limit
- [ ] Update `docs/` user docs and TMS design cross-links
- [ ] Validate OpenAPI with `./gradlew :docs:build`

---

## 8. References

1. [Design of Table Maintenance Service in Gravitino](table-maintenance-service-design.md) (Apache
   PR [#13386](https://github.com/apache/gravitino/pull/13386), issue [#13488](https://github.com/apache/gravitino/issues/13488))
2. `IcebergUpdateStatsAndMetricsJob` — `maintenance/jobs/.../iceberg/`
3. `Recommender.recommendForOneStrategy` — `maintenance/optimizer/.../recommender/`
4. `QLExpressionEvaluator` / `TriggerExprEvaluator` — `maintenance/optimizer-api/`
5. `CronJobPlanner` / `MaintenanceCronSubmitPipeline` — `plugins/maintenance/.../scheduler/job/cron/`
6. Product PRD: Scheduled Table Maintenance 2.0 (open-source cut: R1–R4)
