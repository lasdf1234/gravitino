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

The **Scheduled (cron) path** does not yet use most of the ranking and measurement pieces the
product already has:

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

Scheduled Table Maintenance 2.0 connects the existing blocks and adds the two missing controls: a
**cluster-wide concurrency cap** and an optional **maintenance window**. On-write (commit) behavior
stays unchanged.

Requirement ids `R1.*`–`R5.*` below match the product PRD. Items marked *(future release)* are
still in scope for this design and the implementation checklist; they may ship after the first
wiring cut.

---

## 2. Goals

1. **Pass-start refresh.** Each Scheduled pass for a scored policy type refreshes statistics for
   covered tables before ranking (R1.1).
2. **One Spark session for refresh.** That refresh is one multi-table Spark job that loops the
   existing per-table measurement; one table failure is logged and the loop continues (R1.2).
3. **Control-plane ranking.** After refresh, evaluate `trigger-expr` / `score-expr` from stored
   metrics on the server; false trigger or negative score drops the table for this pass (R1.4).
4. **Skip refresh where useless.** Snapshot expiration and orphan file removal skip the refresh and
   always run when due (R1.5).
5. **Worst-first submit.** Candidates submit highest score first; ties break on table identifier;
   ranking is per policy type (R2.1, R2.2).
6. **Cluster cap.** Administrators set a metalake max on maintenance jobs in flight; the cap holds
   across all servers with no leader (R3.1, R3.2, R3.3).
7. **Same-table exclusion.** Two maintenance activities never run on the same table at once (R3.4).
8. **Maintenance window.** A Scheduled policy may set start (`timeTrigger`) plus duration; when the
   window closes, stop new submits; running jobs finish; policies with no window drain the pass
   (R4.1–R4.4).
9. **Run now.** Run now ignores the window but still waits for a free cluster slot and same-table
   occupancy (R4.5).
10. **Carry-over without checkpoint.** Tables not reached before the window closes need no saved
    state; the next pass re-measures (if required), rescores, and ranks again (R5.1).
11. **On-write unchanged.** Commit-triggered mode still measures inside the job and does no ranking
    (R2.5).

---

## 3. Non-Goals

1. **Rewriting TMS deployment.** Stay on the in-process plugin and three db-scheduler pools from
   the TMS design — no new daemon or aux port.
2. **Changing commit-job chaining.** Compaction → manifest rewrite → snapshot expiry in one Spark
   job for commit-trigger stays as today.
3. **Replacing soft-slot / `minIntervalMs` semantics** for commit-trigger cooldown.
4. **Automate UI implementation in Apache code.** REST fields for cap and window are in scope;
   Automate page/drawer work (R3.5 UI, R5.2 UI) is tracked separately for the enterprise UI.
5. **Cancelling in-flight Spark jobs** when a window closes.
6. **Cross-metalake global caps.** Cap is per metalake only.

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
`table_snapshot_metrics` as today.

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
| **Duration on Scheduled policy content (chosen)** | Matches Automate "WHEN TO RUN"; start already = `timeTrigger` | Per-policy validation | **Chosen** |
| Separate calendar entity | Flexible recurrence exceptions | New store; overkill for 2.0 | Rejected |

**Chosen:** add optional `windowDurationMs` (name final in API section) next to `timeTrigger` on
policy execution content. Window open = from cron fire time until `fire + duration`. Absent duration
means "run until the ranked pass is drained" (R4.4).

### 4.5 Snapshot-id skip for re-measure *(future release, R1.3)*

Defer filtering to a follow-on: compare current Iceberg snapshot id to
`table_snapshot_metrics.snapshot_id` before adding a table to the refresh list. Until then every
covered table is measured each pass. Design reserves the comparison point in the refresh planner.

---

## 5. Proposal

### 5.0 Requirement map

| Id | Requirement (short) | Size / note |
| -- | ------------------- | ----------- |
| R1.1 | Pass starts with stats refresh for scored types | Small |
| R1.2 | Refresh = one multi-table Spark job | Small |
| R1.3 | Skip re-measure if snapshot id unchanged | Small *(future release)* |
| R1.4 | Evaluate trigger/score from stored metrics | Small |
| R1.5 | Snapshot expiry + orphan skip refresh; always due | None (gate already true) |
| R2.1 | Submit highest score first; tie → identifier | Small |
| R2.2 | Rank per policy type only | None |
| R2.3 | Merge same-type policies into one ranked list | Small *(future release)* |
| R2.4 | Fallback sort for unscored types | Small *(future release)* |
| R2.5 | On-write unchanged | None |
| R3.1 | Metalake max in-flight setting | Small |
| R3.2 | Cap across servers via claim count + lock | Small |
| R3.3 | When full, resume from ranked list as slots free | Small |
| R3.4 | Same-table mutual exclusion | None |
| R3.5 | Cap + window exposed on REST (UI separate) | REST Small / UI separate |
| R4.1 | Optional window = cron start + duration | Small |
| R4.2 | While open, submit in score order up to cap | Covered by R2+R3 |
| R4.3 | On close, stop submit; do not cancel running | Small |
| R4.4 | No window → drain entire pass | None once R2 lands |
| R4.5 | Run now ignores window; respects cap + same-table | Small |
| R5.1 | No carry-over checkpoint | None |
| R5.2 | Pass backlog summary API (+ Automate panel) | Small *(future release)* |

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
  │ Stats refresh Spark job?    │  Skip for snapshot-expiry / orphan (R1.5)
  │ one job, many tables (R1.2) │  Optional snapshot-id filter later (R1.3)
  └─────────────┬───────────────┘
                │ on complete
                ▼
  ┌─────────────────────────────┐
  │ Evaluate trigger + score    │  QLExpressionEvaluator on stored metrics (R1.4)
  │ Drop false / negative       │
  │ Sort desc score, tie id     │  (R2.1); per type (R2.2)
  └─────────────┬───────────────┘
                │
                ▼
  ┌─────────────────────────────┐
  │ Submit loop                 │
  │  - window still open? (R4)  │
  │  - cluster slots free? (R3) │
  │  - table not occupied? (R3.4)│
  │  - claim + submit cron-job  │
  └─────────────────────────────┘
```

Expand no longer truncates to walk order before scoring. It may still **submit** gradually under the
cap and window; the ranked list for the pass is retained in scheduler `task_data` (or an equivalent
pass-state payload on the expand row) so R3.3 can resume when a slot frees without re-walking.

### 5.2 Statistics refresh job

**Behavior:**

- Input: metalake, catalog, list of `{schema, table}` (or table ids resolved at submit).
- Runs existing per-table measurement from `IcebergUpdateStatsAndMetricsJob` in one Spark session.
- On per-table failure: log and continue (R1.2).
- Writes `table_snapshot_metrics` keyed by `(table_id, policy_id, snapshot_id)` as today.
- Counts against the cluster cap like any other maintenance job (uses a dedicated soft-slot policy
  id or a well-known refresh claim key — implementation picks one approach and documents it in the
  PR; refresh must not bypass the cap).

**Control plane:** expand schedules the refresh as a one-shot job (cron pool or a dedicated instance
id prefix such as `stats-refresh:…`). Cron submit for maintenance actions waits until refresh for
that pass reaches a terminal success (partial table failures still count as pass success if the job
completes).

### 5.3 Ranking

Reuse optimizer semantics:

1. Load metrics for `(table, policy)`.
2. Evaluate `trigger-expr` → boolean; false → drop.
3. Evaluate `score-expr` → long; negative → drop.
4. Sort by score descending; tie-break `NameIdentifier` string ascending (R2.1).

**Per type (R2.2):** planner continues one policy (or later one type) at a time; scores are never
compared across compaction vs manifest vs expiry.

**Future R2.3:** merge candidates of the same built-in type across policies into one list, each with
its own policy's expressions.

**Future R2.4:** types without `score-expr` (manifest rewrite) sort by trigger metric descending;
snapshot expiry / orphan sort by oldest `finished_at` first. Until then those types keep catalog
walk order after any refresh skip.

### 5.4 Cluster-wide concurrency cap

#### Storage

Metalake property (preferred over a new table so REST already supports set/unset):

| Property | Type | Required | Description |
| -------- | ---- | -------- | ----------- |
| `gravitino.auto.maintenance.maxInFlightJobs` | int | no | Max live maintenance jobs in the metalake; unset or ≤0 means "unlimited" (legacy behavior) |

Exact key is finalized in OpenAPI / conf docs in the implementing PR; must be readable from Automate
→ Table Maintenance (R3.5).

#### Claim algorithm (R3.2)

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

#### Resume (R3.3)

Expand/pass state keeps the ordered candidate list and cursor. When a submit is deferred for cap,
the expand row (or a follow-up one-shot) is rescheduled shortly; next pick submits the next
unsubmitted candidate if a slot exists and the window is open.

### 5.5 Maintenance window

#### Policy content

Extend Scheduled execution content:

| Field | Type | Required | Description |
| ----- | ---- | -------- | ----------- |
| `timeTrigger` | string | yes for Scheduled | Existing cron (window **start**) |
| `windowDurationMs` | long | no | Window length from fire time; omit = drain pass (R4.4) |

Validation: if set, `windowDurationMs > 0`. Mutually exclusive rules with `commitTrigger` unchanged.

#### Enforcement (R4.3)

Before each candidate submit, compute `windowEnd = passFireTime + windowDurationMs` (when duration
present). If `now >= windowEnd`, stop submitting for this pass; do not cancel running jobs.

#### Run now (R4.5)

Manual Run now / Run all **does not** consult the window. It still:

1. Waits for cluster cap slot (same claim path as cron).
2. Waits for same-table occupancy / soft-slot.
3. Does **not** apply `minIntervalMs` (existing Run now / cron vs commit split).

### 5.6 Carry-over and backlog

**R5.1:** no persistent "remaining tables" checkpoint. Next `timeTrigger` builds a fresh covered set,
refresh, and ranking.

**R5.2 (future):** record a pass summary `(candidates, submitted, carriedOver)` and expose it on a
maintenance overview REST field for Automate → Table Maintenance. Until then existing coverage /
last-pass timestamp remain.

### 5.7 API changes

#### Metalake property for cap

**Old behavior:** no metalake-level maintenance concurrency limit.

**New behavior:** optional property (see §5.4). Servers enforce on every maintenance submit
(cron, commit, Run now, stats refresh).

**Migration:** unset property → unlimited (current behavior).

#### Policy content duration

**Old behavior:** Scheduled policies only have `timeTrigger`.

**New behavior:** optional `windowDurationMs` on Iceberg maintenance policy contents that support
Scheduled mode.

**Migration:** existing policies omit the field → R4.4 drain behavior.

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

##### Future: pass backlog (R5.2)

```http
GET /api/metalakes/{metalake}/maintenance/overview
```

Response gains optional `lastPass` object: `candidates`, `submitted`, `carriedOver`, `fireTime`,
`windowEnd`. Exact shape locked in that PR.

### 5.8 User process

1. Admin sets metalake max in-flight (Automate → Table Maintenance or metalake properties API).
2. Admin creates/updates a Scheduled policy with `timeTrigger` and optional `windowDurationMs`.
3. At cron fire, TMS expands the policy, runs the multi-table stats refresh (if required), ranks
   tables, and submits under the cap while the window is open.
4. Operator uses Run now for an urgent table: request ignores the window, still respects cap and
   same-table exclusion.
5. After the window closes, remaining tables wait for the next scheduled pass (no manual
   checkpoint).

### 5.9 Implementation process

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
| `MaintenanceCronSubmitPipeline` | Cluster cap check before claim; window already gated in planner |
| `TableMaintenanceActionMetaService` | Count live claims by metalake; lock for check-and-claim |
| Policy content DTOs / OpenAPI | `windowDurationMs` |
| Metalake properties | Cap key documentation + validation |
| Run now path | Bypass window; share cap claim helper |

### 5.10 Backward compatibility

| Area | Impact |
| ---- | ------ |
| Commit / on-write | None (R2.5) |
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
6. *(Future)* A table whose snapshot id is unchanged since last measurement is not re-measured
   (R1.3).

---

## 7. Task Breakdown

### Phase 1 — Cap and window primitives

- [ ] Add metalake property for `maxInFlightJobs` + validation/docs
- [ ] Implement metalake-scoped live-claim count + check-and-claim under row lock
- [ ] Add `windowDurationMs` to policy content (API, DTO, serde, OpenAPI)
- [ ] Enforce window end in Scheduled submit path; Run now bypasses window only
- [ ] Unit tests for cap races (two nodes / last slot) and window boundary

### Phase 2 — Refresh and ranking

- [ ] Extend stats job to multi-table list in one Spark session (continue on per-table error)
- [ ] Wire expand/cron: schedule refresh then wait before ranking
- [ ] Control-plane trigger/score evaluation from `table_snapshot_metrics`
- [ ] Sort candidates (score desc, identifier asc); remove walk-order early truncate for scored types
- [ ] Skip refresh for snapshot expiry and orphan (confirm gate behavior)
- [ ] Unit + integration tests for refresh→rank→submit ordering

### Phase 3 — Pass resume and polish

- [ ] Persist pass candidate cursor for cap deferral (R3.3)
- [ ] Share cap helper across cron, commit, Run now, and refresh submits
- [ ] Update `docs/` user docs and TMS design cross-links
- [ ] Validate OpenAPI with `./gradlew :docs:build`

### Phase 4 — Future-release PRD items

- [ ] R1.3 Snapshot-id skip before refresh list
- [ ] R2.3 Merge same-type policies into one ranked list
- [ ] R2.4 Fallback sort keys for unscored types
- [ ] R5.2 Pass summary persistence + overview REST field (UI tracked elsewhere)

---

## 8. References

1. [Design of Table Maintenance Service in Gravitino](table-maintenance-service-design.md) (Apache
   PR [#13386](https://github.com/apache/gravitino/pull/13386), issue [#13488](https://github.com/apache/gravitino/issues/13488))
2. `IcebergUpdateStatsAndMetricsJob` — `maintenance/jobs/.../iceberg/`
3. `Recommender.recommendForOneStrategy` — `maintenance/optimizer/.../recommender/`
4. `QLExpressionEvaluator` / `TriggerExprEvaluator` — `maintenance/optimizer-api/`
5. `CronJobPlanner` / `MaintenanceCronSubmitPipeline` — `plugins/maintenance/.../scheduler/job/cron/`
6. Product PRD: Scheduled Table Maintenance 2.0 (requirements R1.1–R5.2)
