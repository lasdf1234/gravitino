<!--
  Copyright 2026 Datastrato Inc.
-->

# Design: Approval Notification

## 1. Background

Glossary, KB, and semantic-model approval flows can submit changes and have users with
`MANAGE_DEFINITIONS` approve or reject them. Those operations update review state and audit logs,
but they do **not** create a **per-user notification** on submit or on approve/reject: nothing
tells a specific user that something needs their action, or that their submission was approved or
rejected (with a reason when rejected).

Submitters and reviewers therefore learn about pending reviews and outcomes only by checking the
item or calling review APIs. This design covers the PRD “approval notifications” section (wire types
remain `REVIEW_*`): durable notifications in the **database**, an inbox API to read them, and a
**generic Enterprise notification service** whose first caller is approval. Approval decides
**who** to notify and **what** to say; the notification module only **stores, delivers, and
expires** what the caller asks for—without failing or slowing review APIs. This phase wires four
review producers—**glossary term**, **KB article**, **semantic model version**, and **generated
proposal**—when each submit/approve/reject path exists. Ontology is out of scope until it joins the
review queue.

---

## 2. Goals

1. **Tell people about approval activity.** When someone submits a change for review, or when a
   reviewer approves or rejects it, the system creates one of three notifications:
   `REVIEW_REQUESTED`, `REVIEW_APPROVED`, or `REVIEW_REJECTED`. Each notification has a level, a
   link to the related object (via structured `payload`) and who did the action. Clients render
   copy from `type` + `payload` (no server-composed `message` field on `NotificationRequest`).
2. **Notify the right people (caller-owned rules).** On submit, notify every user who can manage
   definitions on the item’s domains or metalake (`MANAGE_DEFINITIONS`), but **not** the person who
   submitted. On approve or reject, notify the submitter, and **close** related “please review”
   notifications so reviewers are not left with stale open requests. Recipient eligibility lives in
   the approval / entity modules; the notification service does not re-implement those rules.
3. **Readable from an inbox API.** Save notifications in the database and let each user list them,
   mark one as read, or mark all as read via three **internal API** endpoints (`/api/internal/…`).
   Unread badge can use
   `notifications.length` from `GET …/notifications?status=unread` (no separate count API in this
   phase).
4. **Never break review APIs.** Writing a notification must not make submit / approve / reject fail
   or become slow. Recipient resolution and `send` are **business-side follow-up** on successful
   approval actions; delivery failures are logged and absorbed.
5. **Keep storage bounded.** A **daily** cleanup job drops rows older than `retentionDays` and trims
   each user to `MAX_PER_USER` rows; user lifecycle deletes run immediately when users are removed.
6. **Require verified authentication (no `simple`).** Per-user inbox is meaningless without
   distinct, verified principals. If `gravitino.authenticators` **includes** `simple` (alone or
   mixed with oauth/basic/kerberos), this feature is **fully disabled**—not merely “anonymous →
   401”. See **Authentication prerequisite** under Internal API.
7. **Ship a reusable notification capability.** Approval is the first producer. Schema and internal
   `send` / `closeUnreadByCorrelation` APIs must not require schema changes or notification-module
   edits when later types (ownership, drift, jobs, …) are added. See **Generality and future
   extensions**.

---

## 3. Non-Goals

1. **No email, Slack, webhooks, or digests in this phase.** Delivery here is the durable inbox +
   internal APIs only. Later channels fan out from the same stored notification via
   `NotificationChannel`, without new producers per channel. Keep `NotificationRequest`
   channel-agnostic.
2. **No other notification kinds in this phase.** Ownership, role, encryption, integrity,
   semantic-model drift, generation, Git-export, and catalog ops alerts are out of scope for
   **shipping** approval notification. They should become new `type` values + callers of the same
   `NotificationService.send` API—**without** changing the notification module or DDL.
3. **No new submit / approve / reject APIs.** Glossary, KB, and semantic model still own those
   flows. This design only requires the **approval entry point** (`ApprovalService`) to resolve
   recipients and call `NotificationService` when those actions succeed.
4. **No public REST API to create notifications.** `send` is an **internal Java API** only, so a
   caller naming arbitrary recipients is not a security concern for HTTP clients.
5. **No EventBus / `ApprovalNotificationListener` in this phase.** Producer is
   `ApprovalService` → `NotificationService` on approval success paths. If OSS events need notifications later, a
   thin listener may adapt events into `NotificationRequest`s; that adapter is optional, not the
   required path.

---

## 4. Solution Investigations

| Approach                                                                            | Pros                                                                                                                                                                                | Cons                                                                                                                                                                                                                           | Decision                                      |
| ----------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ | --------------------------------------------- |
| **A. EventBus → `ApprovalNotificationListener` owns recipient rules**               | Reuses existing listener plugin pattern; keeps approval service thinner                                                                                                             | Recipient rules (domain moves, group holders, Import/Git submitters) already live in approval/entity modules; duplicating them in a listener creates open questions and forces every new kind to change the notification stack | Rejected for this design                      |
| **B. Caller decides recipients; notification module only stores/delivers** (chosen) | Business eligibility stays with approval/entity; notification module stays generic; easier to test “who” vs “store/read/retention” separately; later kinds add a type + caller only | ApprovalService (or a small helper it owns) builds `NotificationRequest` on successful review actions                                                                                                                          | **Chosen**                                    |
| **C. Approval-specific tables/columns only**                                        | Slightly simpler first DDL                                                                                                                                                          | Blocks reuse; API already needs `approvalId` / `submissionNo` / `publishedResourceId` that DDL would not store without a `payload` (or one column per kind)                                                                    | Rejected; use common columns + `payload` JSON |

---

## 5. Proposal

### Overview

```
Submit / approve / reject / REQUEST_CHANGES / WITHDRAW / …
        │
        ▼
ApprovalService  (submit / approve / reject / … succeeds)
        │
        ├─ resolve recipients via entity module
        │    (e.g. EntityApprovalCallback#listEligibleReviewers)
        │    + expand groups → member users + drop disabled (caller / steward lookup)
        │
        ├─ NotificationService.closeUnreadByCorrelation(correlationKey)
        │                                                 // when round leaves review
        │
        └─ NotificationService.send(NotificationRequest)  // caller integration; must not fail review
                │
                ▼
           InboxChannel → notification_meta → internal APIs
```

1. Approval submit / approve / reject (and other round-leaving actions) succeed and persist review
   state.
2. **`ApprovalService` integrates notifications on those success paths** (the same entry point
   product teams already use—not entity callbacks such as glossary `submitDraft` in isolation):
   ask the entity module for eligible **user** recipients (group expansion and disabled filtering
   here), build a `NotificationRequest` (`recipients`, `NotificationType`, `NotificationLevel`,
   `actor`, `payload` with `kind` / deep-link fields, caller-defined
   `correlationKey`), call `NotificationService.send`, and when a round leaves review call
   `closeUnreadByCorrelation` first or as specified. Notify write failures must not fail or slow
   submit / approve / reject.
3. `NotificationService` does **not** compute business eligibility and does **not** accept group
   names as recipients. It persists one row per **user** name in `recipients` via `InboxChannel`.
4. **Round correctness is owned by the caller against `approval_request`.** That table is the
   source of truth for whether a round is still `IN_REVIEW`, and it covers
   `REQUEST_CHANGES` / `WITHDRAW` (and replacement) which a notification-row `EXISTS` guard alone
   cannot. **`ApprovalService`** (not the notification module) serializes the **final** round check
   with inbox write/close using the **existing `approval_request` row lock**
   (`selectByIdForUpdate` / `lockRequestForUpdate`): resolve recipients first (lock not required),
   then in a **short** transaction lock the approval row, re-read that the expected
   `submissionNo` is still `IN_REVIEW` (or that the decision just applied), and only then call
   `send` / `closeUnreadByCorrelation`. If the round already advanced or left review, **skip**
   that notify write so a late `send` cannot fold into a newer unread row and rewrite
   `correlation_key`. The notification module only offers **close-unread-by-correlation**, not
   approval-state probing or approval-row locking.

### Rough Java shape (notification module)

```java
// Notification module: generic, no approval/domain eligibility logic
NotificationService.send(NotificationRequest request);
NotificationService.closeUnreadByCorrelation(String correlationKey);

enum NotificationType {
  REVIEW_REQUESTED,
  REVIEW_APPROVED,
  REVIEW_REJECTED
  // later: OWNERSHIP_TRANSFERRED, ...
}

enum NotificationLevel {
  INFO,
  WARNING,
  CRITICAL
}

NotificationRequest {
  List<String> recipients;          // user names only; caller expands groups beforehand
  NotificationType type;
  NotificationLevel level;
  @Nullable Long metalakeId;
  String actor;
  Map<String, String> payload;      // kind, displayName, approvalId, submissionNo,
                                    // publishedResourceId, entityType, entityFullName, ...
  @Nullable String correlationKey;  // caller-defined; service matches on it for close
}
```

**Recipients (PRD-aligned):** inbox `recipient` is always a **user name**. PRD does not model
“notify a group” as a first-class API; for approval only, stewards who hold
`MANAGE_DEFINITIONS` via a **group role** are expanded to **member users** in the **caller**
(steward lookup) before `send`. Other 2.0 types do not expand groups in this phase. Never persist a
group name as `recipient`.

**`type` vs `kind`:** `NotificationType` is the wire/event type (`REVIEW_*`). `kind` is only a
**message / payload label** (`glossary term`, `KB article`, `semantic model version`,
`generated proposal`)—put it in `payload` (e.g. `kind`, `displayName`), not as a second top-level
event enum.

**`closeUnreadByCorrelation`:** closes **open unread** rows matching `correlation_key` for **all
recipients**—no `type` argument. The key alone is the close unit. For approval, only
`REVIEW_REQUESTED` sets `correlationKey` on `send` (outcomes leave it **null**), so leave-review
close never touches APPROVED/REJECTED rows. The name makes “mark request tasks done” explicit
versus user mark-read.

`send` is **internal Java only**—no REST create endpoint. **`group_key` is not on the
request**: folding is an inbox implementation detail. The notification module derives (or omits)
`group_key` from `type` + `payload` using a per-type policy—callers do not pass a fold key.

### Review lifecycle (approval caller)

**Single integration producer: `ApprovalService`.** Emit inbox rows from the approval entry point
only (not from entity callbacks such as glossary `submitDraft` / `rejectCandidate`). Those entity
methods can be reused by other workflow actions—for example discard may call both internally while the
recorded action is a single `DISCARD`. Wiring notifications to the entity methods would falsely emit
submit + reject for a discard. If the review action does not succeed, **no** `send` /
`closeUnreadByCorrelation` runs. Discard (and other non-review actions) either emit no
inbox rows in this phase or a dedicated future type—not `REVIEW_REQUESTED` / `REVIEW_APPROVED` /
`REVIEW_REJECTED`.

| Lifecycle moment    | When                                                                      | ApprovalService action                                                                                                                                                                                                          |
| ------------------- | ------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Review submitted    | Submit / resubmit / **automated replacement** enters or stays `IN_REVIEW` | Close prior round’s open `REVIEW_REQUESTED` for this approval (previous `correlationKey`); `listEligibleReviewers` → `send(REVIEW_REQUESTED)` to **human** stewards (even when `actor` is CI / run ID)                          |
| Review approved     | Approve succeeds                                                          | `closeUnreadByCorrelation(key)` then `send(REVIEW_APPROVED)` to decision recipient **when that actor is a real user**; skip outcome notify for CI-only actors; payload includes **stable published resource id** when available |
| Review rejected     | Reject succeeds                                                           | Same close; `send(REVIEW_REJECTED)` to real-user decision recipient only; deep link via **approvalId + submissionNo** (pending name alone is not enough)                                                                        |
| Round leaves review | `REQUEST_CHANGES`, `WITHDRAW`, replacement closing the open round         | `closeUnreadByCorrelation(key)` only (no new outcome type in this phase). Later resubmit / replacement that opens a new round is “Review submitted”.                                                                            |

**Correlation key (approval):** `correlationKey = "approval:{approvalId}:{submissionNo}"`
(lowercase producer prefix `approval`, ASCII colon, decimal id, colon, decimal submission number, no
spaces). Resubmit advances `submissionNo` and therefore gets a new key. Set this key **only** on
`REVIEW_REQUESTED` (so `closeUnreadByCorrelation(key)` closes that round’s pending requests). 
`REVIEW_APPROVED` / `REVIEW_REJECTED` leave `correlationKey` **null**—round identity for the UI
stays in `payload` (`approvalId`, `submissionNo`). The four producers (glossary / KB / semantic
model / generated proposal) **share** the `approval:` prefix—one `approvalId` space; do **not** put
`NotificationType` or item `kind` in the key. Glossary `candidateRevisionId` / `targetRevision`
remain **content pointers only**—not the correlation key.

**Producer namespace (required for later kinds):** `correlation_key` is opaque to the notification
module. Every producer **must** use a lowercase ASCII prefix so keys cannot collide across systems
(e.g. a future job using bare `"1001:1"` must not close an approval row). Examples:
`approval:…`, `ownership:…`, `drift:…`, `job:…`. Prefer lowercase (`approval:`), not `Approval:` /
title case. Capture the **verified actor** and, when metalake-scoped, resolved **`metalakeId`**
on the request thread **before** any async notify handoff so a rename while work waits cannot drop or
misroute the write.

**Actor identity.** Notify work must use the **caller-captured** actor on `NotificationRequest`, not
`PrincipalUtils.getCurrentUserName()` (or equivalent thread-local principal) on a background thread;
that can resolve to `anonymous` even when the original request was verified.

**Automated replacement / non-UI submitters (chosen rule).** Trusted internal paths such as
`ApprovalService.replaceActiveSubmission` (Import, Git CI, …) may pass a CI principal or **run ID**
as `actor` with **no** interactive HTTP user. That must **not** suppress steward notify:

| Notification                          | When the round still needs human review                                         | Rule                                                                                                                                                                                                                                                                                                                   |
| ------------------------------------- | ------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `REVIEW_REQUESTED`                    | Always (UI submit **or** automated replacement that leaves / keeps `IN_REVIEW`) | **Send** to eligible **human** stewards (same decision-policy recipients as a normal submit). Do **not** skip merely because `actor` is a CI principal / run ID or there is no browser session.                                                                                                                        |
| `REVIEW_APPROVED` / `REVIEW_REJECTED` | Decision succeeds                                                               | If the latest submission actor is a **real metalake user** with an inbox → send the outcome to that user (and membership rules above). If the actor is only a CI principal / run ID (no personal inbox) → **skip outcome notify** in this phase (still `closeUnreadByCorrelation` for the round’s `REVIEW_REQUESTED`). |

Do **not** treat “no verified HTTP principal” the same as “feature off / skip all `send`” on these
trusted approval entry points. The inbox **read** APIs and the `simple`-authenticator gate still
apply to end users; automated producer wiring is server-side and uses caller-supplied steward
`recipients` plus an opaque `actor` string for payload / audit context.

### Notification types

| Type               | Level   | UI copy pattern (client-rendered from `type` + `payload`)           |
| ------------------ | ------- | ------------------------------------------------------------------- |
| `REVIEW_REQUESTED` | info    | `Review requested: {kind} {displayName}, {new/edit} by {submitter}` |
| `REVIEW_APPROVED`  | info    | `Approved by {reviewer}: {kind} {displayName}`                      |
| `REVIEW_REJECTED`  | warning | `Rejected by {reviewer}: {kind} {displayName} ({one-line reason})`  |

Store **`type` + `payload` only**; the UI (or a later channel) renders i18n, links, and the lines
above. Callers do **not** pass a pre-rendered `message` on `NotificationRequest`.

**Item `kind` values** (payload / message labels only—not `NotificationType`): `glossary term`,
`KB article`, `semantic model version`, `generated proposal`. Store as `payload.kind` (and
`payload.displayName`, etc.).

**Folding (Relaticle-style: module-owned `group_key`).** Whether Inbox merges rows depends on
whether the notification module sets a non-null `group_key` on the row. That value is **not** a
`NotificationRequest` field.

| Stored `group_key`        | Behavior                                                                                                           |
| ------------------------- | ------------------------------------------------------------------------------------------------------------------ |
| **Non-null** (stable key) | Same `(recipient, group_key)` while unread → update that row (`group_count + 1`, refresh `payload` / `updated_at`) |
| **`NULL`**                | **No fold**: skip merge; always `INSERT` a new unread row; `group_count` stays 1                                   |

In this phase the module policy is: fold **`REVIEW_REQUESTED`** (pending resubmit merges unread)
using a key derived from metalake + type + stable object identity in `payload`; do **not** fold
`REVIEW_APPROVED` / `REVIEW_REJECTED` (`group_key = NULL`). Only **`REVIEW_REQUESTED`** writes
`correlation_key` for approval; outcomes leave it null. Later types opt into fold via module
policy only—not via a request field. Non-approval callers may omit `correlation_key` or set their
own **prefixed** producer-defined key.

**Closing a round’s requests.** Whenever a round leaves `IN_REVIEW`, the caller invokes
`closeUnreadByCorrelation(correlationKey)` (all recipients for that key). Do **not** close by
object path alone—that would mark a newer round’s request closed when a delayed older decision
arrives.

**Resubmit after close (chosen rule).** Fold targets **only** rows with `unread_row = 1`. For
approval, `closeUnreadByCorrelation` **must** set `closed_at` **and** mark the row read
(`read_at` set, `unread_row = NULL`) so the closed round leaves the unread fold slot. Same
`group_key` (same pending object) on a later submit therefore finds **no** unread fold row and
**INSERT**s a fresh `REVIEW_REQUESTED` (`group_count = 1`, new `correlation_key`). Do **not**
update a closed row in place—that would keep the prior `closed_at` / actor on the new request.
Later unread repeats for the new round fold onto that **new** row only. Historical closed/read
rows with the same `group_key` may remain until retention deletes them.

**Cross-replica / late work (acceptance).** These interleavings must hold:

1. Late decision for round N must not close open `REVIEW_REQUESTED` for round N+1 (close is
   correlation-scoped).
2. A `send(REVIEW_REQUESTED)` for round N must not leave a stale open request after the round
   already left `IN_REVIEW`. After a decision, `closeUnreadByCorrelation` runs regardless of
   whether the REQUESTED row has become visible yet. A notification-table `EXISTS` on outcome
   rows is **not** the source of truth.
3. **Late fold must not rewrite a newer round’s key.** Example: worker A read round 1, worker B
   replaced with round 2 and wrote unread `REVIEW_REQUESTED` (`correlation_key` for round 2); A’s
   delayed `send` for round 1 must **not** fold into B’s row and change `correlation_key` back to
   round 1 (or approving round 2 would close zero rows). **Mitigation (approval module):** under
   the `approval_request` row lock, re-check round identity before `send`; if the locked row is no
   longer that round / no longer `IN_REVIEW`, skip the write. Do **not** put this lock in the
   notification module.

### Who receives `REVIEW_REQUESTED` / decision notify

**Owned by the approval / entity modules** (e.g. `EntityApprovalCallback#listEligibleReviewers`),
not by `NotificationService`.

**Eligible reviewers** come from the entity’s **decision policy**, not a naive union of every
domain on the event. For ordinary glossary/KB edits this is typically effective
`MANAGE_DEFINITIONS` on the governing metalake/domain (per-object ALLOW/DENY). For a **KB move**
(and any dual-authority change), only principals who can **decide that proposal**—authority on
**both** source and destination per #3918—receive `REVIEW_REQUESTED`. A source-only steward must
not get the task. Glossary moves check the destination; KB / semantic model check both sides where
product rules require it.

**Group expansion and filtering disabled users** run in the **caller** (steward lookup) before
`send`. PRD: 2.0 generally does not notify groups; **approval is the exception** that expands group
role holders to **member user names** at record time. `NotificationRequest.recipients` is therefore
`List<String>` of **user names only**. Inbox `recipient` is always a user; never persist a group
name.

**Exclude** the **latest submission actor** (the verified individual who submitted / resubmitted
this round)—not merely “the holder”. A group may hold a returned proposal while one member
resubmits: exclude that member from `REVIEW_REQUESTED`; on approve/reject, notify that **same
individual actor** as the decision recipient (not the group name, and not every group member unless
product policy later says otherwise)—**only if that actor is still an active member** of the
approval metalake; if they were removed, skip decision notify (do not write by bare name into the
unified inbox). Steward lookup failures log **ERROR** and yield an **empty** recipient set (PRD
steward rules); `send` with an empty list is a no-op after log. Membership filtering is entirely
on this caller path—see **Metalake membership** under the data model.

### Data model: `notification_meta`

One **Enterprise** table in the Gravitino metadata store (Enterprise schema / upgrade scripts; do
**not** change OSS tables). Same shape as other relational meta tables: epoch-ms timestamps;
`notification_id` assigned by server `GravitinoEnv.idGenerator().nextId()` (same as other meta
tables), **not** DB auto-increment. No `audit_info` / version / `deleted_at`—rows are hard-deleted by
retention and lifecycle cleanup (same idea as append-style tables such as `scim_error_history`).
Column `level` is `info` / `warning` / `critical`.

**Generic columns + `payload`.** Approval-specific fields (`approvalId`, `submissionNo`,
`publishedResourceId`, entity type/name for display, reason, …) live in a **`payload` JSON** map so
we do not add a column per kind. That also closes the gap where the inbox API returns those fields
but a narrow DDL would not store them. Prefer a **stable recipient identity** (e.g. user id when
available) over name-only addressing; this phase may still store the verified user name string if
that is what the metalake user model exposes today, but the column semantics are “inbox principal”,
not “approval entity path”.

**Metalake on a row (optional).** `notification_meta` is a **per-recipient inbox**, not a
metalake membership table like `user_meta`. `metalake_id` is **nullable**: set when the event is
about a metalake-scoped object; leave **NULL** for global / IdP-scoped kinds that have no metalake.

**Metalake-scoped approval rows set `metalake_id`.** Prefer resolving and attaching numeric
**`metalakeId` on the `NotificationRequest` before `send`**. On insert, `InboxChannel` persists it.
Missing id for a metalake-scoped approval notify → log **ERROR**, skip write. Metalake **rename**
updates `metalake_meta.metalake_name` only; **`metalake_id` is stable**.

**Metalake membership (delivery vs visibility vs delete).** PRD inbox is **one per user** across
every metalake the caller **still belongs to**; each row carries its `metalake_id`. That does
**not** mean a removed member should keep receiving that metalake’s approval outcomes into the
unified bell.

| Concern                              | Owner                                         | Rule                                                                                                                                                                                                                                                                                                                                                                                               |
| ------------------------------------ | --------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Delivery** (whether to `send`)     | **Caller** (`ApprovalService`)                | Before `send`, drop anyone who is **not** an active member of the notify `metalakeId` (stewards and the decision recipient). Covers removal **before** the decision and removal **while** notify work is still pending: re-check membership under the same success-path integration that locks `approval_request` when needed. Do **not** put membership checks inside `NotificationService.send`. |
| **Visibility** (list / unread badge) | **Notification inbox read path**              | `GET …/notifications` returns only: rows whose `metalake_id` is **NULL** (global), **or** whose `metalake_id` is a metalake the caller **currently** belongs to. Same filter for the unread badge (`status=unread` length). Hides stale rows if any exist.                                                                                                                                         |
| **Delete**                           | **User lifecycle → notification cleanup API** | On remove-from-metalake / metalake-user delete: call `deleteForUser` (or equivalent) for that `recipient` **and** `metalake_id`. Full user removal deletes all rows for `recipient`. **`send` never deletes** rows as a side effect of “not a member”.                                                                                                                                             |

This phase may still persist `recipient` as the verified **user name** string if that is what the
metalake user model exposes on the write path; membership is enforced by the **caller at send** and
by **list filtering**, not by making `NotificationService.send` resolve metalake user ids. A later
change to store a stable metalake-user id in `recipient` (or a parallel column) is optional and not
required to close the “kicked out of A, rejection reappears in the global bell” hole.

**Read vs closed.** Separate *read* (“I’ve seen it”) from *closed/resolved* (“the underlying item
was handled”). Approvals need both: for approval rounds, `closeUnreadByCorrelation` **must** set
`closed_at` **and** mark the row read (`read_at` / `unread_row = NULL`) so it leaves the unread
badge **and** the unread fold slot (see **Resubmit after close**). Future kinds (tasks, alerts)
reuse the same states; non-approval producers may document a different close-vs-read policy.
`unread_row` remains the fold/unread uniqueness helper driven from `read_at`.

```sql
CREATE TABLE IF NOT EXISTS `notification_meta` (
    `notification_id` BIGINT(20) UNSIGNED NOT NULL COMMENT 'notification id',
    `metalake_id` BIGINT(20) UNSIGNED DEFAULT NULL COMMENT 'metalake id when event is metalake-scoped; null for global kinds',
    `recipient` VARCHAR(128) NOT NULL COMMENT 'recipient principal (user); never a group name alone',
    `type` VARCHAR(64) NOT NULL COMMENT 'notification type',
    `level` VARCHAR(16) NOT NULL COMMENT 'notification level: info, warning, or critical',
    `actor` VARCHAR(128) DEFAULT NULL COMMENT 'principal who caused the event, null if none',
    `payload` JSON DEFAULT NULL COMMENT 'caller-defined structured fields (approvalId, submissionNo, ...)',
    -- NULL = do not fold; non-null = fold unread rows with the same key
    `group_key` VARCHAR(64) DEFAULT NULL COMMENT 'optional fold key; null means always insert',
    `group_count` INT UNSIGNED NOT NULL DEFAULT 1 COMMENT 'identical unread event count when folded; always 1 if group_key is null',
    -- Caller-defined round/item key; notification module only matches on it for close
    `correlation_key` VARCHAR(128) DEFAULT NULL COMMENT 'caller-defined correlation; e.g. approval:{approvalId}:{submissionNo}',
    `created_at` BIGINT(20) UNSIGNED NOT NULL COMMENT 'created at in ms',
    `updated_at` BIGINT(20) UNSIGNED NOT NULL COMMENT 'updated at in ms',
    `read_at` BIGINT(20) UNSIGNED DEFAULT NULL COMMENT 'read at in ms, null means unread',
    `closed_at` BIGINT(20) UNSIGNED DEFAULT NULL COMMENT 'resolved/closed at in ms, null means still open',
    -- App-maintained: 1 while unread, NULL when read — same UNIQUE idea as glossary live_row.
    `unread_row` INT DEFAULT NULL COMMENT '1 while unread, null when read; with group_key enforces one unread fold row',
    PRIMARY KEY (`notification_id`),
    UNIQUE KEY `uk_nm_rcp_unread` (`recipient`, `group_key`, `unread_row`),
    KEY `idx_nm_rcp_read` (`recipient`, `read_at`),
    KEY `idx_nm_rcp_upd` (`recipient`, `updated_at`),
    KEY `idx_nm_gk_read` (`group_key`, `read_at`),
    KEY `idx_nm_corr` (`correlation_key`),
    KEY `idx_nm_upd` (`updated_at`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin
  COMMENT 'generic notification metadata';
```

Unread means `read_at IS NULL` (PRD R1). Inbox writes and mark-read **must** maintain `read_at` and
`unread_row` together. For approval, `closeUnreadByCorrelation` **must** set `closed_at`, `read_at`,
and `unread_row = NULL` together so a later same-`group_key` send cannot fold into a closed row.

| Index                                       | Purpose                                                                                                |
| ------------------------------------------- | ------------------------------------------------------------------------------------------------------ |
| UNIQUE `(recipient, group_key, unread_row)` | At most one unread per group when `group_key` is set; null `group_key` does not block many unread rows |
| `(correlation_key)`                         | `closeUnreadByCorrelation`                                                                             |
| `(recipient, read_at)`                      | Unread list filter                                                                                     |
| `(recipient, updated_at)`                   | Newest-first list (and later paging if added)                                                          |
| `(group_key, read_at)`                      | Fold helpers                                                                                           |
| `(updated_at)`                              | Retention sweep by age                                                                                 |

#### Group key and `correlation_key`

**Fold key `group_key` (derived by the notification module, not on `NotificationRequest`):**

```
group_key = hex(SHA-256( metalakeId + NUL + type + NUL + stableObjectKey ))
```

`stableObjectKey` is taken from `payload` when the per-type policy says to fold (e.g. entity type +
encoded full name for `REVIEW_REQUESTED`). Only `REVIEW_REQUESTED` gets a non-null fold key in this
phase. `REVIEW_APPROVED` / `REVIEW_REJECTED` keep `group_key` **`NULL`**. Missing inputs for a
folding type → log ERROR and skip fold (insert without merge) or skip write—document the chosen
behavior in implementation notes.

**`correlation_key` (not a fold key):** opaque to the notification module except for storage and
`closeUnreadByCorrelation`. Approval uses `"approval:{approvalId}:{submissionNo}"` from the request.
Other producers define their own **prefixed** keys (e.g. `ownership:…`, `job:…`) or leave **NULL**.

**Inbox write path (`send`):**

1. Treat `recipients` as **user names only**; empty list → log and return (caller already expanded
   groups / dropped disabled users).
2. Persist `payload` JSON (including `kind` / `displayName` when provided); copy `correlationKey`
   from the request onto `correlation_key`.
3. **Derive** `group_key` from `type` + `payload` (+ `metalakeId`) per module policy (never from a
   request field).
4. If `group_key IS NULL` → **direct `INSERT`** (`unread_row = 1`). Done.
5. If `group_key` is set →
   `UPDATE ... SET group_count = group_count + 1, payload = ?, updated_at = ?, correlation_key = ?
   WHERE recipient = ? AND group_key = ? AND unread_row = 1`;
   if zero rows, `INSERT` (`unread_row = 1`); on unique-key conflict, retry / treat as fold.
   (On resubmit fold, refresh the row’s `correlation_key` to the **latest** caller key.)

**Mark-read.** In one statement set `read_at` to current epoch ms and `unread_row` to `NULL`
(idempotent if already read).

**`closeUnreadByCorrelation(correlationKey)`.** Mark matching rows (`correlation_key`, still open)
for **all recipients**—no `type` filter. For approval (only `REVIEW_REQUESTED` rows carry the
key): set `closed_at`, `read_at`, and `unread_row = NULL` in one update (required—see **Resubmit
after close**). Optionally also pass `metalake_id` for defense. Do **not** close by object path /
stored `group_key` alone for approval rounds.

### Retention and cleanup

Aligned with PRD R7. One **daily** job per running server (`notification-retention-%d` daemon; first
run ~1 minute after `NotificationService.start()`, then every **24 hours**). Each run **hard-deletes**
in order:

1. **Age:** all rows with `updated_at < now − retentionDays` (`gravitino.notification.retentionDays`,
   default **90**, must be ≥ 1). Read and unread alike (includes `REVIEW_REQUESTED`).
2. **Per-user cap:** for each `recipient` with more than **`MAX_PER_USER` (1000)** rows, delete the
   excess oldest by `updated_at ASC`, `notification_id ASC`—**read/closed rows first**, then unread
   if still over cap.

No per-insert cap; no soft delete (`deleted_at`). Writes do not trigger cleanup. Between daily runs
a user may temporarily have more than 1000 rows.

| Trigger                                                   | Action                                                                                                                                                                     |
| --------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| User deleted from the metalake / removed as metalake user | Lifecycle calls notification cleanup: `DELETE` rows with that `recipient` **and** `metalake_id` (does **not** touch `metalake_id IS NULL`). **Not** triggered from `send`. |
| User fully removed (IdP / all metalakes)                  | Lifecycle calls cleanup: `DELETE` all rows for `recipient` (scoped and global)                                                                                             |
| Metadata object dropped                                   | **Leave** rows in place; clients resolve missing objects from `payload` themselves                                                                                         |

### Configuration

| Key                                    | Default | Meaning                                                |
| -------------------------------------- | ------- | ------------------------------------------------------ |
| `gravitino.notification.retentionDays` | `90`    | Age cutoff for step 1 of the daily sweep (hard delete) |

No EventBus listener keys are required for this phase. Enabling the feature is: relational store +
non-`simple` authenticators + approval wiring that calls `NotificationService` on success paths.

### NotificationService (generic producer + inbox reader API)

| Method                                                             | Role                                                                                                               |
| ------------------------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------ |
| `send(NotificationRequest)`                                        | Persist/fold for each resolved user recipient (and fan-out to enabled channels later). **Internal Java API only.** |
| `closeUnreadByCorrelation(correlationKey)`                         | Close open unread rows for that key (all recipients).                                                              |
| `list` / mark one / mark all                                       | Inbox internal APIs                                                                                                |
| `deleteForUser` / delete by `recipient` (+ optional `metalake_id`) | Inbox lifecycle cleanup                                                                                            |
| `start` / `close`                                                  | Retention scheduler (+ later channel workers if any)                                                               |

**Visibility.** Callers only ever read rows where `recipient` is themselves. Listing does **not**
re-check privileges on the linked object, but **does** apply the metalake-membership filter above
(PRD: one inbox across metalakes the caller still belongs to). Mark-read of another user’s id
returns **404**, not 403.

`send` does **not** validate metalake membership and does **not** delete rows when a name is “not
a member”. Membership gating is caller-side before `send`; deletes are lifecycle cleanup only.

`send` / `closeUnreadByCorrelation` must **not** fail or slow submit / approve / reject (absorbed
delivery failures). How approval schedules notify work (sync vs async) is an implementation detail
as long as review APIs stay safe. External channels should deliver asynchronously once implemented.

### Internal API (inbox)

#### Authentication prerequisite

Approval notifications are a **per-user** feature and require a **verified** principal per request.

**Gate (config, not “which authenticator won this request”):** if `gravitino.authenticators`
**lists `simple` at all**—alone or mixed with `oauth` / `basic` / `kerberos`—the feature is
**fully disabled**. Presence of a stronger authenticator does **not** keep the feature on: under a
mixed config, a request can still be authenticated by `simple` without verifying identity.
Operators who want the inbox must configure authenticators **without** `simple`.

| Situation                                                               | Inbox internal APIs (list / mark-read / read-all) | Producer write path (`send`)                                                                                                                                                                                                       |
| ----------------------------------------------------------------------- | ------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `simple` **listed** in `gravitino.authenticators` (alone or mixed)      | **Unavailable** → **401** (or equivalent)         | **Do not** start / **skip** all persist (log at WARN); never write rows                                                                                                                                                            |
| `simple` **not** listed; request has a verified non-anonymous principal | Allowed; scope to that verified user              | Use **caller-supplied** actor / recipients only                                                                                                                                                                                    |
| `simple` not listed, but principal missing / anonymous                  | **Unavailable** → **401**                         | HTTP-driven writes: **skip**; do **not** write `recipient = anonymous`. Trusted **server-side** approval paths (e.g. automated replacement) may still `send(REVIEW_REQUESTED)` to steward user names—see **Automated replacement** |

All **three** endpoints scope to the **verified** caller principal (no user parameter)—the same
identity the authentication filter already validated for this HTTP request. Do **not** treat a
name from an unverified `simple` path as the recipient.

**Write path:** at the approval API boundary (submit / approve / reject), capture the verified
human actor when present. For automated replacement, capture the CI / run-id `actor` for `payload`
/ audit context, resolve **human** steward `recipients`, and still emit `REVIEW_REQUESTED`. Do not resolve
actor from a detached background principal.

**Acceptance:** mixed authenticator configs that still include `simple` keep the feature off; when
`simple` is absent, delivery attributes rows to the caller-supplied actor (not `anonymous`).
Automated replacement still notifies stewards; outcome notify requires a real-user decision
recipient.

**No cursor / page API in this phase.** `GET …/notifications` returns **one array** (newest first):
every stored row for the caller matching `status` (no `limit`). Daily sweep targets **`MAX_PER_USER`
(1000)** per user but runs once per day, so the array may be longer until the next run. No
`cursor`/`nextCursor`. Badge: `GET …/notifications?status=unread` and `notifications.length`
      (`status` is required; there is no default).
**Agreed product contract:** inbox APIs and the UI are intentionally unpaged; there is **no**
separate unread-count endpoint. This **supersedes** the older notifications PRD / #3591 “paged list
+ separate count” shape for this design (follow-ups may sync that wording in the PRD if needed). The
list contract must remain able to grow into a count endpoint, pagination, or push (SSE/WebSocket)
later without breaking clients.

Documented in `docs-enterprise/open-api/notifications.yaml` (tag `notifications`).

There is **no** public or internal HTTP API to create a notification; only server-side
`NotificationService.send`.

#### Notification row (response fields)

| Field                           | Type             | Description                                                                                         |
| ------------------------------- | ---------------- | --------------------------------------------------------------------------------------------------- |
| `id`                            | string (decimal) | `notification_id` as a **decimal string** in JSON (see below) — mark-one-read                       |
| `metalakeName`                  | string, optional | Current name from `metalake_id` when set; omit/null for global rows                                 |
| `type`                          | string           | `type` (`REVIEW_REQUESTED`, `REVIEW_APPROVED`, `REVIEW_REJECTED`, …)                                |
| `level`                         | string           | `info` / `warning` / `critical`                                                                     |
| `approvalId`                    | string (decimal) | From `payload` — **required** on `REVIEW_*`                                                         |
| `submissionNo`                  | int              | From `payload` — **required** on `REVIEW_*` with `approvalId`                                       |
| `entityType` / `entityFullName` | string, optional | From `payload` — secondary context; **not** sufficient alone after reject of never-published CREATE |
| `publishedResourceId`           | optional         | From `payload` on `REVIEW_APPROVED`: stable id of the published resource                            |
| `creator` / `actor`             | string, optional | Actor who caused the event                                                                          |
| `payload`                       | object, optional | Full structured map; clients render copy from `type` + `payload`                                    |
| `count`                         | int              | `group_count`                                                                                       |
| `createdAt` / `updatedAt`       | int64            | Epoch ms                                                                                            |
| `readAt`                        | int64, nullable  | Null or omitted while unread (`read_at IS NULL` in store)                                           |
| `closedAt`                      | int64, nullable  | Null while still open (`closed_at IS NULL` in store)                                                |

**UI link contract:** `REVIEW_REQUESTED` / `REVIEW_REJECTED` → open approval detail by
`approvalId` (+ `submissionNo` / reason as needed). Do not rely on pending type+name alone (reject
of a never-certified CREATE removes the pending item; a later same-name object must not hijack the
link). `REVIEW_APPROVED` → prefer `publishedResourceId` (or equivalent stable published identity).

**JSON long IDs as decimal strings.** `RandomIdGenerator` can emit values above JavaScript’s
`Number.MAX_SAFE_INTEGER` (\(2^{53}-1\)). Encode `id` and `approvalId` in list/detail JSON as
**decimal strings** (same pattern as other Enterprise DTOs: Jackson
`@JsonSerialize(using = ToStringSerializer.class)` on the `long` field—e.g. glossary
`TermPublicationDTO.termId`). The DB column and mark-read path parser stay `long` /
`Long.parseLong`. Acceptance: list → mark-read round trip with an id above \(2^{53}\).

#### GET `/api/internal/notifications`

**Query:**

| Field    | Type   | Required | Description                                                                                      |
| -------- | ------ | -------- | ------------------------------------------------------------------------------------------------ |
| `status` | string | **yes**  | `unread`, `read`, or `all`. Filters by `read_at`. Omitted or other values → **400**. No default. |

| `status` | Rows returned         |
| -------- | --------------------- |
| `unread` | `read_at IS NULL`     |
| `read`   | `read_at IS NOT NULL` |
| `all`    | no read/unread filter |

This phase’s UI may only use `unread` and `all`; `read` is reserved so the enum stays symmetric and
extensible (later open/closed filters can grow beside it without renaming the parameter). Callers
must pass `status` explicitly every time (no implicit default to `unread`). Do **not** reuse the name
`state`—that word collides with row lifecycle (`closed_at`) in prose and reviews.

**No** `user` / `limit` / `cursor` in this phase.

**Metalake filter (required):** after `status`, keep only rows with `metalake_id IS NULL` **or**
`metalake_id` in the caller’s **current** metalake membership set. Rows for metalakes the caller
left must not appear in list or unread badge—even if a stale write exists.

**Response:** `200` — `{ code, notifications[] }` (all matching rows after status + membership
filter). Order: `updated_at DESC`, `notification_id DESC`. Empty when notifications are off
(non-relational store).

#### POST `/api/internal/notifications/{id}/read`

**Path:** `id` = `notification_id` from list. **Behavior:** Marks one notification read; already-read is success again.
Unknown / other user’s id → `404`. Response `204`.

#### POST `/api/internal/notifications/read-all`

**Body / query:** none (recipient = caller).

**Behavior:** Marks every unread notification for the caller read → `204`.

### Feature wiring (this phase)

**This phase wires four approval producers** into the shared review queue. Each product’s
submit / approve / reject (and round-leaving actions) goes through **`ApprovalService`**, which
calls `NotificationService.send` / `closeUnreadByCorrelation` on success. The notification module
does not learn product rules; producers only differ in **`payload.kind`**, **display name**,
**steward eligibility**, and **deep-link fields**.

| # | Producer                      | `payload.kind`           | In this phase?                                     |
| - | ----------------------------- | ------------------------ | -------------------------------------------------- |
| 1 | Glossary term review          | `glossary term`          | Yes                                                |
| 2 | Knowledge Base article review | `KB article`             | Yes                                                |
| 3 | Semantic model version review | `semantic model version` | Yes                                                |
| 4 | Generated proposal review     | `generated proposal`     | Yes                                                |
| — | Ontology item review          | (later)                  | **No** — wire when Ontology joins the review queue |

**Shared call pattern** (all four):

```
approval action succeeds (ApprovalService)
    → listEligibleReviewers (or equivalent) → List<String> user names
       (expand group role holders; drop disabled; exclude latest submitter)
    → short txn: lock approval_request row (selectByIdForUpdate)
         → re-check expected submissionNo / still IN_REVIEW (or decision applied)
         → re-check recipients still active metalake members (drop if removed)
         → if stale → skip notify write
         → else NotificationService.send / closeUnreadByCorrelation
```

Recipient resolution stays **outside** the lock when possible; the final round check, membership
re-check, and inbox call use the `approval_request` row lock when racing with transitions. The
notification module never locks approval tables and never membership-checks inside `send`.

| Lifecycle                                    | Call                                                                                           | Recipients                                                          |
| -------------------------------------------- | ---------------------------------------------------------------------------------------------- | ------------------------------------------------------------------- |
| Submit / resubmit → `IN_REVIEW`              | Close prior round’s `REVIEW_REQUESTED` if needed; then `send(REVIEW_REQUESTED)`                | Eligible stewards (not submitter)                                   |
| Approve                                      | `closeUnreadByCorrelation(key)` + `send(REVIEW_APPROVED)` when latest submitter is a real user | Decision recipient = latest human submitter (skip if CI-only actor) |
| Reject                                       | `closeUnreadByCorrelation(key)` + `send(REVIEW_REJECTED)` when latest submitter is a real user | Same                                                                |
| `REQUEST_CHANGES` / `WITHDRAW` / replacement | `closeUnreadByCorrelation(key)` only                                                           | —                                                                   |

**Common `NotificationRequest` fields** (every producer fills these the same way):

| Field            | Value                                                                                                   |
| ---------------- | ------------------------------------------------------------------------------------------------------- |
| `recipients`     | `List<String>` **user names only** (caller already expanded groups)                                     |
| `type`           | `REVIEW_REQUESTED` / `REVIEW_APPROVED` / `REVIEW_REJECTED`                                              |
| `level`          | `INFO` for requested/approved; `WARNING` for rejected                                                   |
| `metalakeId`     | Resolved numeric id when metalake-scoped (required for these four)                                      |
| `actor`          | Verified submitter or reviewer captured on the request thread                                           |
| `correlationKey` | On **`REVIEW_REQUESTED` only**: `"approval:{approvalId}:{submissionNo}"`; **null** on APPROVED/REJECTED |
| `payload`        | See per-producer table; always includes `kind`, `displayName`, `approvalId`, `submissionNo`             |

**`payload` keys every producer should set:**

| Key                             | When                             | Notes                                                                                                                                               |
| ------------------------------- | -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------- |
| `kind`                          | Always                           | One of the four labels above (message / UI label, not `NotificationType`)                                                                           |
| `displayName`                   | Always                           | Human-readable name used in UI copy patterns                                                                                                        |
| `change`                        | `REVIEW_REQUESTED`               | `new` (first draft into review) or `edit` (change to an already published / certified item)                                                         |
| `approvalId`                    | Always                           | Decimal string in JSON responses                                                                                                                    |
| `submissionNo`                  | Always                           | Round number; part of `correlationKey` after the `approval:` prefix                                                                                 |
| `entityType` / `entityFullName` | Optional                         | Secondary context only — **not** enough alone after reject of never-published CREATE                                                                |
| `publishedResourceId`           | `REVIEW_APPROVED` when available | Stable id for the published object page                                                                                                             |
| `reason`                        | `REVIEW_REJECTED`                | Comment from the reject/decide API (same text the reviewer submitted); client renders it in inbox copy, e.g. `(definition conflicts with Customer)` |

#### How each producer fills parameters

**1. Glossary (`kind = glossary term`)**

|                              |                                                                                                                 |
| ---------------------------- | --------------------------------------------------------------------------------------------------------------- |
| `displayName`                | Term name (e.g. `Active Customer`)                                                                              |
| Steward eligibility          | Effective `MANAGE_DEFINITIONS` on governing domain ∪ metalake; **glossary moves** use **destination** authority |
| `REVIEW_REQUESTED` deep link | Approval detail via `approvalId` + `submissionNo` (Define review queue)                                         |
| `REVIEW_APPROVED` deep link  | Prefer `publishedResourceId` → published **term** page                                                          |
| `REVIEW_REJECTED` deep link  | Approval detail via `approvalId` (do not rely on pending name alone)                                            |

**2. KB (`kind = KB article`)**

|                     |                                                                                                                                         |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `displayName`       | Article title / name (e.g. `Onboarding Guide`)                                                                                          |
| Steward eligibility | Same `MANAGE_DEFINITIONS` base; **KB moves** (dual-authority) require principals who can decide **both** source and destination (#3918) |
| Deep links          | Same pattern as glossary: queue via `approvalId` for requested/rejected; published **article** id on approve                            |

**3. Semantic model version (`kind = semantic model version`)**

|                     |                                                                                                                                           |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `displayName`       | Model + version label (e.g. `product_usage v3`)                                                                                           |
| Steward eligibility | `MANAGE_DEFINITIONS` on the model’s domains ∪ metalake; apply **both-sides** rules where product policy requires (moves / dual authority) |
| Deep links          | Requested/rejected → approval detail; approved → published **model / version** via `publishedResourceId` when available                   |

**4. Generated proposal (`kind = generated proposal`)**

|                     |                                                                                                                         |
| ------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `displayName`       | Proposal label (e.g. `run-0418 metrics pack`)                                                                           |
| Steward eligibility | Same shared review queue and steward rules as semantic-model review                                                     |
| Deep links          | Same as semantic model version (queue vs published resource)                                                            |
| Note                | Still emits only `REVIEW_*` types — not generation-run / drift / Git-export alerts (those are later non-approval types) |

**UI copy examples** (four kinds × three types; rendered client-side):

| kind                     | `REVIEW_REQUESTED`                                                         | `REVIEW_APPROVED` / `REVIEW_REJECTED`                                                                                                    |
| ------------------------ | -------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------- |
| `glossary term`          | `Review requested: glossary term Active Customer, edit by alice`           | `Approved by bob: glossary term Active Customer` / `Rejected by bob: glossary term Active Customer (definition conflicts with Customer)` |
| `KB article`             | `Review requested: KB article Onboarding Guide, new by alice`              | `Approved by bob: KB article Onboarding Guide` / `Rejected by bob: KB article Onboarding Guide (missing required section)`               |
| `semantic model version` | `Review requested: semantic model version product_usage v3, edit by alice` | `Approved by bob: …` / `Rejected by bob: … (breaking source mapping)`                                                                    |
| `generated proposal`     | `Review requested: generated proposal run-0418 metrics pack, new by alice` | `Approved by bob: …` / `Rejected by bob: … (duplicate metric names)`                                                                     |

Producers may ship wiring when their submit/approve/reject paths exist; the notification stack can be
ready first. Tests may call `NotificationService` directly for PRD acceptance 9–11 until each
feature is wired.

### End-to-end flow

1. Alice edits an `APPROVED` glossary term and submits it for review. When submit succeeds,
   `ApprovalService` resolves eligible **user** reviewers (decision policy; expand group role holders;
   drop disabled; Alice excluded), builds `NotificationRequest` with
   `type = REVIEW_REQUESTED`, `correlationKey = "approval:1001:1"`,
   `payload = { kind, displayName, approvalId, submissionNo, … }`, verified actor Alice, and
   resolved `metalakeId`. Failed submit / discard paths do not call `send`.
2. `NotificationService.send` writes unread rows for the supplied user names. Alice does not
   receive `REVIEW_REQUESTED`.
3. Bob lists unread notifications, opens the row via `approvalId` from `payload`, and marks it read.
4. Bob rejects. On reject success, `ApprovalService` calls
   `closeUnreadByCorrelation("approval:1001:1")` then `send(REVIEW_REJECTED)` to Alice
   (`correlationKey` null; deep link via `payload.approvalId` / `submissionNo`, not pending name alone).
5. If Bob had approved, Alice would get `REVIEW_APPROVED` with `publishedResourceId` in `payload`;
   the same key-only close applies before the outcome `send`.
6. `REQUEST_CHANGES` / `WITHDRAW` likewise `closeUnreadByCorrelation("approval:1001:1")`
   without a new outcome type. That close marks Bob’s round-1 request read (`unread_row` cleared).
   Alice’s later resubmit uses `submissionNo = 2` → `"approval:1001:2"`; `send` finds no unread fold
   row for the same `group_key` and **INSERT**s a new unread `REVIEW_REQUESTED` for Bob (does not
   revive the closed row’s `closed_at`). An old outcome (null `correlation_key`) does not block or
   clear `"approval:1001:2"`. Round openness is always checked against `approval_request`.

### Generality and future extensions

This phase ships approval only, but the data model and API must not close the door on what comes
next. Check proposed schema and APIs against these goals:

1. **More notification types.** Ownership/role changes, encryption/integrity alerts, semantic-model
   drift, job / Git-export failures, catalog ops. Adding a type should only mean extending
   `NotificationType` (+ a caller). **No schema change**, and **no change to the notification
   module** beyond the enum. Item `kind` labels stay in `payload`.
2. **More channels.** Email, Slack, webhooks, digests need per-user preferences / subscriptions /
   mute, rate limiting, and templates. Keep `NotificationRequest` **channel-agnostic** so a channel
   can be added without touching producers.
3. **Structured content only.** Store `type` + `payload`; UI or each channel renders (i18n, links,
   rich formatting). No `message` field on `NotificationRequest` or in `notification_meta`.
4. **A generic table.** No approval-fixed column semantics for entity path or correlation. Use
   common fields plus `payload` and a caller-defined `correlation_key`. Identify recipients by a
   stable identity rather than only a display name when the identity model allows.
5. **Generic state.** Separate *read* (`read_at`) from *closed/resolved* (`closed_at`). Many future
   kinds (tasks, alerts) need the second state as well as approvals.
6. **Producer-agnostic entry point.** A plain internal `send` API usable from any module. EventBus
   becomes just one possible adapter later, not the required path.
7. **Room to scale the read side.** Keep a list contract that can grow into a count endpoint,
   pagination, or push (SSE/WebSocket) without breaking clients.

---

## 6. Work Plan and Checklist

| Phase | Work                                                                                                                                                                                                                              |
| ----- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1     | Enterprise `notification_meta` migrations (`payload`, `correlation_key`, `closed_at`); `InboxChannel` + generic `NotificationService.send` / `closeUnreadByCorrelation`; daily retention+cap sweep; three internal APIs + OpenAPI |
| 2     | Approval integration in `ApprovalService`: on success → resolve recipients → **`approval_request` row lock** → re-check round → `send` / `closeUnreadByCorrelation`                                                               |
| 3     | Four producers (glossary term / KB article / semantic model version / generated proposal): submit·approve·reject / REQUEST_CHANGES / WITHDRAW → `ApprovalService` with per-round `correlationKey` + `payload.kind`                |
| 4     | Docs; PRD 9–11 acceptance (tests may call `NotificationService` until features wire)                                                                                                                                              |

Implementation checklist:

- [ ] Production path is `ApprovalService` success integration → `NotificationService.send` /
      `closeUnreadByCorrelation` only; **no** `ApprovalNotificationListener` / EventBus dual-write in this
      phase.
- [ ] `send` is **internal Java only** (no REST create endpoint).
- [ ] Notification module does **not** compute decision-policy eligibility; caller supplies
      `List<String>` **user** recipients (group expansion + disabled filter in steward lookup);
      `NotificationType` / `NotificationLevel` enums; `kind` in `payload`;
      `closeUnreadByCorrelation(correlationKey)` (no `type` arg).
- [ ] Integration producer is `ApprovalService` only; failed review actions / discard through that
      entry point do not emit false submit+reject (or any review notify). Automated replacement /
      CI actor: still `send(REVIEW_REQUESTED)` to human stewards; skip APPROVED/REJECTED when there
      is no real-user decision recipient (always close the round’s REQUESTED).
- [ ] DDL stores structured fields in `payload` JSON; API still returns `approvalId` /
      `submissionNo` / `publishedResourceId` (and optional entity context) for UI deep links.
- [ ] Separate `read_at` and `closed_at`; `closeUnreadByCorrelation(key)` closes open rows for that
      `correlation_key` (approve/reject/`REQUEST_CHANGES`/`WITHDRAW`/replacement) and **must** mark
      those rows read so resubmit with the same `group_key` **INSERT**s a new unread row (never
      folds into a closed row). Approval only puts the key on `REVIEW_REQUESTED`.
- [ ] Round races / late `REVIEW_REQUESTED`: `ApprovalService` holds the existing
      **`approval_request` row lock** for the final round re-check + `send`/`close` (recipients may
      resolve outside the lock); stale round → skip write so fold cannot rewrite a newer
      `correlation_key`. Notification module does **not** lock approval rows; notification-row
      `EXISTS` is not the source of truth.
- [ ] Approval persist: request carries resolved `metalakeId` when metalake-scoped; column remains
      nullable for global kinds; list resolves `metalakeName` only when set.
- [ ] Recipients follow decision policy (moves: both sides / destination per product rules); expand
      groups to users; exclude latest submission actor; decision notify goes to that actor; never
      store group name as `recipient`. **Caller** drops non-members of the notify metalake before
      `send` (including after queued work wakes). **`send` does not** membership-check or delete.
      Remove-from-metalake lifecycle deletes that `recipient`+`metalake_id`; list/badge filter to
      current membership (+ global `metalake_id IS NULL`).
- [ ] JSON `id` / `approvalId` are decimal strings via `ToStringSerializer` (DB/path remain `long`);
      acceptance covers list→mark-read with id &gt; \(2^{53}\).
- [ ] If `gravitino.authenticators` **includes** `simple` (alone or mixed) → feature **fully off**
      (inbox unavailable; `send` does not persist). Enabling oauth/basic/kerberos alongside `simple`
      does **not** keep the feature on.
- [ ] Without `simple`: inbox scopes to the **verified** request principal; anonymous / missing →
      **401**.
- [ ] Approval boundary captures verified actor into `NotificationRequest`; workers use **only**
      that actor (never worker-thread `getCurrentUserName()`).
- [ ] Callers pass `correlationKey` on `NotificationRequest` only—**no** `groupKey` field. Approval
      sets `approval:{approvalId}:{submissionNo}` on **`REVIEW_REQUESTED` only** (outcomes leave it
      null); later producers use their own lowercase prefix. Module derives fold `group_key` for
      `REVIEW_REQUESTED` from type + payload; APPROVED/REJECTED store `group_key` null; leave-review
      calls `closeUnreadByCorrelation(key)` before/with outcome notify as specified.
- [ ] Mark-read updates `read_at` and `unread_row` together; fold predicate uses `unread_row = 1`
      only (closed/read rows with the same `group_key` are not fold targets).
- [ ] Listener/EventBus is **out of scope** for this phase; notify delivery failures do not fail or
      slow submit / approve / reject APIs.
- [ ] Daily sweep: age delete (`retentionDays`) then per-user cap (`MAX_PER_USER` 1000,
      read/closed-first); no cap on insert; remove-from-metalake / full user delete as lifecycle
      table; dropped objects do not cascade-delete.
- [ ] Schema and `send` API reviewed against **Generality and future extensions** (kinds, channels,
      structured content, generic state, producer-agnostic entry, read-side growth).
