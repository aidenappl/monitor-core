# AGENTS.md — alerts/ (monitor-core)

The alerting subsystem: rules, the evaluation loop, notification channels, routing
policies, service groups, alert history, and the alert SSE hub. Read the root
`../AGENTS.md` first for repo-wide conventions.

**Since migrations 119-122 this package no longer owns its own storage.** Alert rules,
notification channels, notification policies and service groups are MariaDB rows whose SQL
lives in `query/*.query.go` and whose types live in `structs/`. What is left here is the
behaviour: the evaluation loop, the routing decision, the notifier, the SSE hub, and the two
ClickHouse tables that did NOT move (`alert_states`, `alert_history` — see root §6
*Stores*). Handlers in `routes/alerts.go` call `query.` directly for the pure-MariaDB CRUD
and `alerts.` only for the three operations that genuinely span both stores.

**This package is data plane only.** Under `MON_ROLE=app` (root `../AGENTS.md` §6 *Roles*)
`alerts.Init` never runs, so `alert_states` and `alert_history` are not created; the
evaluator goroutine and the alert SSE hub are never started; `routes.AlertNotifHub` stays
nil; and `buildRouter` registers none of the alert-rules / notification-channels /
service-groups / notification-policies / alert-history routes or `/v1/alerts/stream`.
Under the default `MON_ROLE=both` — the deployed configuration — all of it runs exactly as
before. Note that this is the *whole* alerting surface, including the four groups whose
storage is now pure MariaDB: they are gated with the evaluator that consumes them rather
than with the store they happen to sit in, because a rule that no process in this role
evaluates is worse than absent — it looks configured.

One consequence for `Init`: it still seeds the four default notification policies, into
MariaDB, on the **data plane**, rather than from `bootstrap/` where the other seeders live.
That keeps the set of processes that create those rows exactly what it was before the move,
and its gate changed from "no `is_default` row" to "the table is empty" — which is what makes
the cutover's ordering rule (root §8) work: after `backfill-config` has run, the table is
non-empty and `Init` seeds nothing.

## Files

| File | Responsibility |
|---|---|
| `alerts.go` | The **cross-store** operations (`ListRules`, `GetRule`, `DeleteRule` — each joins or removes a MariaDB row alongside its ClickHouse state), the ClickHouse `State`/`HistoryEntry` types and their reads/writes, and `Init()` (creates `alert_states` + `alert_history`, and seeds the default notification policies into MariaDB). |
| `evaluator.go` | The evaluation loop. Reads enabled rules from MariaDB, queries ClickHouse per rule, runs the firing/pending/resolved state machine, records history, publishes SSE, calls the router. |
| `router.go` | Given a firing/resolved alert, selects matching **notification policies** (read from MariaDB) and hands each channel to `Delivery.Deliver` on its own goroutine. A channel id that no longer resolves is logged and skipped. |
| `delivery.go` | **Resilient delivery** (root AGENTS.md §8 *Alert delivery*): `IsTransient` (which failures are worth retrying), the in-process retry (`SEND_ATTEMPTS`=3, 2s→4s, capped 30s), the durable outbox (`monitor.notification_outbox`, migration 140 — row written before the first send, deleted on success) and `RunOutbox`, the data-plane worker that re-sends due rows every 30s, across restarts. |
| `policies.go` | Only `PolicyMatchers` now — the decoded shape of a policy's `matchers` blob, which `matchPolicy` reads. The CRUD and `ReorderPolicies` are `query/notification_policies.query.go`. |
| `service_groups.go` | Only `ResolveServiceGroups` now — the "which groups contain this service" membership test, which is a Go loop because `services` is a JSON array MariaDB cannot index into. The CRUD is `query/service_groups.query.go`. |
| `notifier.go` | Actually sends a notification for a channel type (webhook / slack / email / pagerduty). 10s timeout. Server-wide email goes over SMTP or Courier per `MAIL_PROVIDER` (`sendSMTP`, `sendCourier`, `courierError`; root AGENTS.md §8 *Alert mail*); under `smtp`, `MAIL_FALLBACK=courier` re-sends a temporarily failed SMTP mail through Courier (`sendSMTPWithFallback`). SMTP sends are bounded (`SMTP_DIAL_TIMEOUT` 10s, `SMTP_SEND_TIMEOUT` 30s) — `smtp.SendMail` had no timeout at all. `SendAlert` is the router's entry: email channels get the whole `AlertMail`. |
| `alert_email.go` | `AlertMail` and its Courier `generic` template data (`Data()`): brand, title by state, Details, links into monitor-web, escaping. SMTP keeps `renderAlertEmail`. |
| `alert_hub.go` | In-memory pub/sub hub fanning state-change events out to SSE subscribers (`/v1/alerts/stream`). |

## Domain model

- **Rule** — `type` ∈ {`threshold`,`absence`,`rate_change`}, `metric` ∈
  {`count`,`sum`,`avg`,`min`,`max`}, `condition` ∈ {`gt`,`lt`,`gte`,`lte`,`eq`},
  `threshold`, `field` (required for non-count metrics; must be a `data.*` key),
  `query_filters` (JSON array), `evaluation_interval_seconds`, `for_seconds` (must
  stay firing this long before notifying), `cooldown_seconds` (re-notify throttle),
  `priority`, `enabled`. (`metric` also takes `p50`/`p95`/`p99` since 137.) The three
  second fields are bounded — interval and `for` ≤ 86400, cooldown ≤ 604800, 0 allowed —
  and `threshold` is **required** for `threshold`/`rate_change` rules (a missing or cleared
  one used to save as 0, so `count > (blank)` fired on one event); absence rules ignore it.
- **Notification channel** — `type` ∈ {`webhook`,`slack`,`email`,`pagerduty`} + a
  JSON `config`, plus the last test outcome (`last_test_*`, 138).
  `channel_check.go` holds `ValidateChannelConfig` (can this config ever deliver?) and
  `DeliveryReason` (a failure as one safe sentence — never the destination).
- **Notification policy** — routing rule with a `position` (evaluated in order) that
  maps matching alerts (by service group / priority / etc.) to channels.
- **Service group** — named set of services referenced by policies.
- **State** (per rule) — `ok`/`firing`, `value`, `fired_at`, `resolved_at`,
  `last_notified_at`. **ClickHouse**, rewritten every evaluation. The evaluator reads a
  project's states once per tick with `ListAllStates` and writes every evaluated rule's
  state in one multi-row INSERT with `UpsertStates`; `GetState` serves the single-rule
  API read.
- **History entry** — append-only firing/resolved log surfaced at `/v1/alert-history`.
  **ClickHouse**, with a 90-day TTL — which is the single strongest reason it stayed there.

**Where each lives:** Rule, Channel, Policy and Service group are **MariaDB**
(`monitor.alert_rules`, `notification_channels`, `notification_policies`,
`service_groups`; migrations 119-122), as `structs.AlertRule`,
`structs.NotificationChannel`, `structs.NotificationPolicy`, `structs.ServiceGroup`. State
and History are **ClickHouse**. The enum-shaped fields above are now real MariaDB `ENUM`s;
the Go validation maps in `query/alert_rules.query.go` survive as the pre-flight that
returns a 400 naming the field instead of errno 1265.

## Evaluation flow (evaluator.go)

```
main.go starts Evaluator.Run(ctx)  → 15s ticker → evaluateAll
  evaluateAll: now = clock()  (BEFORE the listing)
    listEnabledRules → query.ListEnabledAlertRules(db.SQL)  [MariaDB, no FINAL]
    drop lastEnd/pendingSince/retryAt/inherited/unsaved of rules no longer listed
    first successful listing only: mark its rules "inherited"
    per rule: skip while now < retryAt (a failed window retries once per interval)
      skip unless unscheduled or a complete window [lastEnd, lastEnd+interval) ≤ now-settle
      first such rule of a project → ListAllStates(project)  [once per project per tick;
                                    on error skip that project's rules this tick]
      persisted = unsaved[rule] ?? the project's row for it
      unscheduled → seed: inherited with a saved row → resume from its updated_at
                          else floor(now-settle) - interval
      dueWindows: > 5 behind → log the skipped span, jump to the latest, drop the hold
      per window, oldest first: evaluateRuleState(rule, from, to) → (value, isFiring)
        [branches on rule.Type — see below]; on error stop, hold lastEnd, set retryAt
        applyWindow: !firing → ok (drop hold); ok + firing → for_seconds>0 ? hold from
          this window's end (set ONLY on ok→pending), fire once to-hold ≥ for_seconds
          : fire
        lastEnd = window end
      saved ok, a window fired, final window ok → publish as firing (value that fired),
        save firing, log it; the next tick's window resolves it
      notify ONCE, on the persisted-before-tick status → status after the tick:
        ok → firing: onFiring   firing → ok: onResolved
        firing → firing: re-notify only if now-last_notified >= cooldown_seconds
      onFiring/onResolved: RecordHistory + alertHub.PublishStateChange + router.Route
  UpsertStates(evaluated states + unsaved ones not re-evaluated)  [ONE multi-row
    INSERT per tick; on error keep the batch in `unsaved` and retry next tick]
```

**Windows (ING-9).** Each rule walks contiguous half-open windows `[lastEnd,
lastEnd+interval)`; a window is evaluated once its end is older than the **settle** delay,
`FLUSH_INTERVAL + 3 s` (≈ 8 s), so every event is counted exactly once and has been flushed
before its window is read. The interval is `max(evaluation_interval_seconds, 15 s)` with 0
read as 60 s. `lastEnd` is in memory and seeded on first sight, after the project's states
are read. A new or re-enabled rule starts at `floor(now − settle) − interval` (floor on the
interval grid): its latest complete window. A rule **inherited** from the previous process —
in the first successful listing, with a saved state — resumes from that state's `updated_at`
(the old process's tick, read back at whole seconds), so its first window re-reads exactly
the last window the old process evaluated, however long the restart took. Re-reading that
one window reproduces the saved status, so the overlap never notifies twice; seeding further
back would re-send transitions. Seeding from `now` alone gapped whenever the restart
(including the new process's first 15 s tick) outlasted an interval — almost always for a
15 s rule. A restart longer than 5 intervals is a logged jump, not a silent gap. `lastEnd`
advances only past a window whose aggregate succeeded; a ClickHouse error holds it and the
rule is retried **once per interval** (`retryAt`, half a tick early for ticker jitter), so an
outage costs one failing aggregate and one log line per rule per interval. More than 5
windows behind, the rule jumps to the latest complete window, logs the skipped span, and
restarts its `for_seconds` hold (skipped time never counts toward it). A catch-up of ≤ 5
windows notifies **at most once**, against the status persisted before the tick; usually
that is where the final window leaves the rule, but a rule saved ok whose catch-up fired and
cleared (`[1, 0]`, `[1, 1, 0]`) is published as **firing** with the value that fired, logged,
and saved firing — the next tick's window resolves it. Read as its net change (ok → ok) it
was silent: no notification, no history row, no log. Window bounds are whole seconds —
clickhouse-go binds a `time.Time` at second precision. Events flushed later than the settle
delay are still missed (known limit).

**State writes.** A failed `UpsertStates` keeps the whole batch in memory (`unsaved`). Those
states stand in for the stale stored rows on the next tick and are written again with its
batch (even a tick with nothing due), so a transient INSERT error cannot replay a firing or
resolve the tick already sent. A rule that stops being listed drops its unsaved state, so a
deleted rule's row is not written back.

**Known limits.** Only `alert_states` survives a restart. The `for_seconds` hold
(`pendingSince`) is measured in window time but lives in memory, so every restart restarts
it — and since every push rolls monitor-core in both zones, a rule whose `for_seconds` is
longer than the gap between deploys may never fire during a busy run of deploys. Persisting
it needs a column on `alert_states`; that is the owner's call. A process that dies after
publishing a tick but before its INSERT replays those transitions on the next start. An
inherited rule's seed assumes the old process was caught up at its last write: if its last
tick evaluated only part of a catch-up before a ClickHouse error and it then exited, the
windows in between are skipped without a log line. `ListAllStates` failures are retried
every tick (one read per project), not backed off.

The evaluator runs on a **single goroutine**, rules evaluated **sequentially**.
`router.Route` dispatches each channel notification on its **own goroutine** (with a
`defer recover()`), so a slow/unreachable channel can't stall evaluation. Every dependency
(clock, rule listing, state read/write, aggregate, publish, log) is a field on `Evaluator`,
which `evaluator_schedule_test.go` drives with an injected clock.

### Type branching (`evaluateRuleState`, evaluator.go)

`evaluateRuleState(ctx, aggregate, rule, from, to) → (value, isFiring, error)` evaluates
the half-open window `[from, to)` through range helpers (`queryValueForRange`,
`queryCountForRange`, both calling `aggregate` — `queryAggForRange` in production) and
branches on `rule.Type`:

- **`threshold`** (and empty/unknown) — `value` = metric agg over `[from, to)`;
  `isFiring = CheckCondition(value, condition, threshold)`.
- **`absence`** — `value` = `COUNT` over `[from, to)` (ignores metric/field;
  still applies `query_filters`); `isFiring = (value == 0)`.
- **`rate_change`** — `cur` over `[from, to)`, `prev` over `[from-interval, from)` (on
  the timer, exactly the window evaluated before); `value` = percent change
  (`prev==0 ? (cur>0?100:0) : (cur-prev)/prev*100`, div-by-zero guarded);
  `isFiring = CheckCondition(pct, condition, threshold)`.

The timer passes each scheduled window; `EvaluateRuleNow` (test endpoint) passes
`[now-interval, now)` with the same effective interval (so 0 → 60 s) and the same
`queryAggForRange`, so the test result is type-correct and built by the same statement.
`buildAggQuery` emits `timestamp >= ? AND timestamp < ?` for both paths — an inclusive upper
bound would count a boundary event in two contiguous windows.

### UpdateAlertRuleRequest (partial update)

`query.UpdateAlertRule` takes an `UpdateAlertRuleRequest` with **all pointer fields**; a
field is applied only when non-nil. Omitting `enabled` **preserves** it (no longer disables
the rule); numeric fields can be set to 0; enum fields (`type`/`condition`/`metric`/
`priority`) are validated when provided (400 on bad value).

Since the move it is a real partial `UPDATE` of only the named columns, not the old
read-merge-reinsert of the whole row — so two callers editing different fields of one rule
no longer overwrite each other, and `updated_at` is stamped by the column's
`ON UPDATE CURRENT_TIMESTAMP(3)` rather than by Go.
`TestUpdateAlertRuleTouchesOnlyTheNamedColumns` anchors the statement at both ends.

**The policy and service-group updates did NOT get this treatment**, deliberately:
`UpdateNotificationPolicyRequest` and `UpdateServiceGroupRequest` keep the "non-empty wins"
semantics they had, including the wart that omitting `enabled` on a policy **disables** it.
Porting the pointer pattern is a behaviour change and belongs in its own commit, not inside
a store move.

## SQL-injection boundary

`data.*` field names in `field` and in `query_filters` are validated with
`structs.SafeIdentifierRegex` (`^[a-zA-Z_][a-zA-Z0-9_.]*$`) before interpolation into
`JSONExtractString/JSONExtractRaw` (see `numericFieldExpr`, `buildFilterCondition`).
Every extract goes through `guardedDataString` / `guardedDataNumber`: the same
`position(data, '"key"') > 0` guard as `services/` (whose text `evaluator_test.go` pins
too), with the numeric form guarding only the inner extract so a missing key stays NULL
and never counts as 0 in a sum/avg/min/max or a `<` condition. The evaluator takes the key
guard only — no value prefilter.
Non-`data.*` filter columns are whitelisted via `structs.FilterColumns`. **Preserve this
validation on any change** — it's the injection guard.

Both come from `structs/columns.go` and are shared with `services/`. This package used
to carry its own copies, and its regex was the only one that allowed dots — which is
why nested keys such as `user.id` worked in an alert rule but failed in an analytics
query. The permissive (dot-allowing) pattern won, since existing rules depend on it;
it is no weaker, as neither variant admits a quote or a backslash. **Do not re-declare
either here** — a local copy is exactly how the divergence happened.

## Known issues & gaps

**Resolved 2026-07-23:** `rule.Type` branching (`evaluateRuleState`), async
notification dispatch (`router.go`), the partial-update-disables-rule bug and the
`!=0` numeric-guard bug (both via `UpdateRuleRequest` pointer fields), and the
`/v1/alerts/stream` SSE 500 (fixed in `middleware/logging.go` — see root §9 changelog).

**Remaining:**

| Sev | Where | Issue |
|---|---|---|
| 🟡 | `evaluator.go` | **TIMER-DRIVEN evaluation is zone-wide (dated 2026-09-06).** `Evaluator.Run` has a background context, no credential and therefore no project, so `queryAggForRange` aggregates across every project and a threshold counts the whole instance's traffic. A rule **can** opt in with a `{"field":"project","value":"…"}` filter — that is why `project` joined `structs.FilterColumns` — but nothing confines a rule that does not. Closing it needs a `project` column on `alert_rules`/`alert_history` and a decision about who owns the existing rules, which belongs to the phase that gives rules an owner. Migrations 119-122 deliberately did **not** add that column: it would partition six live configuration sets between tenants that share them today, which is a behaviour change rather than a move — but the tables are relational now, so it is one migration per table when the phase comes. **The HTTP half is NOT part of this gap and is scoped:** `EvaluateRuleNow` is reached from `POST /v1/alert-rules/{id}/test` with the request's own context, which `QueryAuthMiddleware` has stamped with a project, so `scope.ProjectPredicate` applies there. It had to be — a rule carries a caller-chosen aggregation, field and filter set, so unscoped that endpoint let an admin key bound to one project read a `count()` or a `max()` over every project's events, one number per request. **Consequence, on purpose:** a rule's test value and the value that fires it can disagree once a second project exists. `queryAggForRange`'s exemption in `scope/chokepoint_test.go` was deleted when this landed. Full statement in the `KNOWN GAP` header of `evaluator.go`. |
| 🟡 | `alerts.go` | **`alert_states` and `alert_history` are still created by an ad-hoc `CREATE TABLE` in `Init()`** — the exact pattern migration 119 condemns, and the last two tables in the repo made that way. They stayed in ClickHouse for good reasons (per-evaluation facts; `alert_history` carries a 90-day TTL with no MariaDB equivalent), but that is an argument about the *store*, not about creating schema from application boot. Giving them migration files means `migrations/007…`, a different runner with its own re-runnability story. |
| 🟡 | `query/notification_policies.query.go` | `NotificationPolicy.RepeatIntervalSeconds` is stored + surfaced but **never read** by the router — re-notify cadence is driven only by the rule's `cooldown_seconds`. Dead field, carried across the move rather than dropped so that the move stayed a move. |
| 🟢 | `query/notification_policies.query.go`, `query/service_groups.query.go` | `UpdateNotificationPolicy` and `UpdateServiceGroup` still use "non-empty wins" (unlike `UpdateAlertRule`, now pointer-based), so `repeat_interval` can't be set to 0, a group's member list can't be emptied, and omitting `enabled` on a policy disables it. Port the pointer pattern if this matters. |
| 🟢 | `structs/AlertRule.struct.go` | `Type`, `Priority`, `Metric` and `Condition` are plain strings, not typed enums with `IsValid()`, even though migration 119 makes each a real MariaDB `ENUM`. Held back on purpose: the typed-enum pass touches the evaluator's type switch, `CheckCondition`'s signature, the router, the notifier and their tests. |

**Closed by migrations 119-122 (the ClickHouse → MariaDB move):**

- `position` had **no uniqueness constraint** and `getNextPosition` was a racy `max+1`. There
  is now `UNIQUE (position)`, and the allocation is a locking read inside the insert's own
  transaction.
- `ReorderPolicies` rewrote rows **one at a time with no transaction** (ClickHouse has
  none), so a mid-loop failure left positions half-updated.
  `query.ReorderNotificationPolicies` is one transaction that vacates the positive range in
  a single negating `UPDATE` before assigning `1..N` — see root §6 *Stores* for why the
  obvious loop cannot work under the new key, and
  `query/notification_policies_query_test.go` for the pins.

## Verification

`gofmt -w -s . && go build ./... && go vet ./... && go test ./...` from repo root.
`evaluator_test.go` covers `CheckCondition`, the rate/absence firing math, the
`numericFieldExpr`/`buildFilterCondition` injection guards and the project-scoping of
`buildAggQuery`. `evaluator_schedule_test.go` drives `evaluateAll` with an injected clock:
every event counted in exactly one window, late-within-settle events counted, `now` taken
before the listing, interval 0 / 1 s clamping, restarts of 60 s and 15 s rules resuming at
the old process's last window (never a gap, never more than one window re-read, a logged
skip past the catch-up cap, re-enabled rules not inherited), ClickHouse errors holding
`lastEnd`, one retry per interval (and per tick under ticker jitter), the >5-window jump,
its log and the `for_seconds` hold it restarts, catch-up notifying at most once and never
silently (a fired-and-cleared catch-up, followed through for a threshold-1 rule after an
outage and after a slow 15 s pass), `for_seconds`, rate_change/absence across windows,
re-enable starting fresh, one state read per project and one INSERT per tick, a failed
state read skipping only its project, a failed INSERT neither replaying a transition nor
writing back a deleted rule, `ListAllStates` reporting a stream that broke partway, and the
timer/test-endpoint statement parity through the real `queryAggForRange`. (Do not name a
test file `*_windows_test.go` — Go reads that suffix as a GOOS build constraint.) The configuration layer is covered from `query/`:
`alert_rules_query_test.go`, `notification_policies_query_test.go` and
`config_tables_query_test.go`.
