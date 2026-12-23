# Queue holds

Commit statuses apply to all pull requests with the same head SHA.
With holds enabled, Shunt waits for each open head to be unique across
the repository, even across target branches. It checks open requests
again before publishing success. Close the duplicate or push a new head
to clear `shared_head`. An existing status cannot be scoped to one PR.

Shunt reads every open PR page before confirming a unique head. It stops
early on a conflict and blocks release if a PR number or head SHA is missing.
The scan and the status write are separate API calls. A PR created after the
scan can still inherit the status. A smaller server page limit increases
the number of reads. Shunt remembers a working fallback page size for the
client lifetime, but never reuses a release decision across PRs.

Holds are optional. For one daemon, set `SHUNT_HOLD_DB` to a dedicated
persistent bbolt file separate from the checkpoint file. For PostgreSQL
checkpoints, set `SHUNT_HOLD_POSTGRES=true` on every replica instead.
The shared store uses the existing checkpoint pool and queue lease.
Upgrade and configure every replica before accepting holds. A replica
without controls can acquire a lease and start work without reading holds.
Keep the same settings on all replicas during upgrades and failover.

Send requests to the current queue owner after its first successful poll.
A standby can return HTTP 403 for a queue it has not published. If the owner
changes, check the receipt on the new owner and reuse the same decision ID
when retrying. HTTP 503 means the operation could not be confirmed.

After a successful lease check identifies another owner, a PostgreSQL
standby publishes a null batch list and forwards authenticated commands.
Removing a managed queue also removes its forwarding entry. Lease errors
disable forwarding until a successful poll. The per-queue slot expires
after 25 seconds. Only the queue owner rechecks permissions and applies the
command on its next poll. The slot never stores the operator token.

When the configured hold store is unavailable, new staging and native
releases wait until ownership and holds can be read.
The database user needs permission to
create the `shunt_holds` and `shunt_control_requests` tables. Local files cannot be combined with
PostgreSQL checkpoints. To migrate an existing hold file, stop the old daemon and all destination
replicas. Wait for their leases to expire. Set only the destination
`SHUNT_POSTGRES_DSN` for the command and run
`shunt import-holds /path/to/holds.db`. This opens the source read-only
and copies all queues, holds, receipts and counters in one transaction.
Malformed records abort the entire import. The destination hold table must be empty. Checkpoint data is separate.
Keep the original file and verify status after enabling shared storage
on all replicas. Do not run both backends against the same queue.
Shunt rejects active ACL, event or quarantine settings without hold storage.
Publish the control endpoint only behind HTTPS. The CLI accepts HTTP only
on a loopback address. Use HTTPS to connect Shunt to Forgejo.

Shunt resolves the caller with the configured Forgejo instance. Use a
personal token that can read your identity. Keep it in
`SHUNT_OPERATOR_TOKEN`, separate from the bot token. Set `SHUNT_API_URL`
to the daemon URL. The bot needs permission to read repository roles and
any configured team memberships. Repository admins and owners can operate by
default. Optional grants are additive and scoped to an exact repository.

```sh
SHUNT_HOLD_ACL='{"example/project":{"users":["operator"],"teams":[42],"roles":["write"]}}'
```

Team IDs refer to the configured Forgejo instance. Supported permission
levels are `admin`, `write` and `read`. Granting an operator role does not
grant merge rights. Protect the database like other administrative audit
data. Receipts include the reason, actor, time and target and have no
automatic retention limit by default. Set `SHUNT_HOLD_RETENTION` to a
duration such as `720h` to expire inactive receipts. Zero disables expiry.
Shunt checks up to 32 receipts per poll and protects active holds.
Choose a window longer than your maximum retry and webhook replay period.
Once a receipt expires, its ID no longer prevents duplicate execution.

## Commands

```sh
shunt holds '{"owner":"example","repo":"project","base":"main"}'
shunt hold '{"owner":"example","repo":"project","base":"main","scope":"pr","pr":7,"reason":"Investigating a flaky test","id":"pause-7"}'
shunt unhold '{"owner":"example","repo":"project","base":"main","scope":"pr","pr":7,"reason":"Resolved","id":"resume-7"}'
```

Send the same JSON with an `action` field to `POST /api/v1/holds` using
`Authorization: Bearer <personal token>`. Use `status`, `hold`, `unhold`,
`cancel` or `cancel_hold`. A GET with owner, repo and base query parameters
returns the same JSON as status. The queue must have completed a poll.
Use a fresh ID per decision. Reusing an ID with different input for the
same user and queue returns HTTP 409. Errors have a stable `error` field.
Shunt checks holds again just before releasing a native merge. A new hold
covering a release in flight returns HTTP 409. If delivery or leadership
is interrupted, the next owner checks the forge for the release. It waits
up to the native merge timeout for evidence before retrying. An unreadable
forge keeps the queue paused. Already released native merges
cannot be recalled. A paused queue still tracks releases in progress through
confirmation or timeout recovery. Other changes take effect at polling boundaries.

| Scope | Required target |
| --- | --- |
| queue | owner, repo and base |
| pr | PR number in `pr` |
| sha | `pr` and its full lowercase `sha` |
| batch | active staging branch in `batch`. Captures the current PR heads |

A new hold or cancel-hold on an already held target returns HTTP 409.
Release the existing hold before changing its terms. Replaying the original
command with its original ID still returns the original result.
To prevent delayed requests from releasing a replacement hold, enable
`SHUNT_REQUIRE_IF_HOLD=true` (Helm `holds.requireIfHold`) on all replicas.
REST, CLI and comment unholds then require `if_hold` or return HTTP 409
(`hold_identity_required`). Automatic resumes already check the original hold.
For a conditional unhold, set `if_hold` to the observed actor and ID joined
by a slash (for example `operator/pause-7`). A missing or different hold
returns HTTP 409. By default, CLI and REST unholds without this field still target the
current decision. An unhold comment without it can only release a hold
from an earlier comment.
An unhold affects only that target. Other holds remain active. Omit
`until` for manual release or set an RFC 3339 deadline. With `on_push`
set to true, supply the original SHA for a PR or SHA hold. A new commit
then retires the hold. A SHA hold only ever matches that exact commit.
If a head lookup fails, Shunt keeps the hold and retries on the next poll.
Deadlines still apply and other pull requests can proceed.
Receipt retention also expires inactive failure counters after their last
failure. Legacy integer counters retain their value until updated or reset.
Set `SHUNT_QUARANTINE_FAILURES` to a positive integer to quarantine an
individual head after that many distinct failed singleton attempts.
Default zero disables quarantine. Failures can accumulate across
reschedules, including across successful checks. Set
`SHUNT_QUARANTINE_RESET_ON_SUCCESS=true` to reset the counter on a successful
singleton check of that exact head. This does not release a hold.
Group failures and cancellations do not count.

By default in-flight checks may finish. Head changes retire stale attempts. A held check can continue past the retry timeout. Only eligible members are retested. Held work
is excluded from retries and new groups. Set `cancel` to true on a hold to request
best-effort cleanup of affected attempts. Configure
`SHUNT_CANCEL_STALE_WORKFLOWS` with **dedicated staging workflows only**.
Never include release or independent CI workflows. Shunt checks the
original bot push, branch, SHA and job attempts. Cleanup runs in the queue reconcile context. A pending cancellation
blocks a replacement for the affected heads until confirmed or resolved.

For a single run use `shunt cancel` or `shunt cancel-hold`. Supply
`scope: "sha"`, `pr`, `sha`, the active branch in `stage` and numeric
Forgejo run ID in `run`, plus queue, ID and reason. Cancellation alone
permits a fresh attempt. The combined operation records the hold before
sending the cancellation. A sent request does not prove the runner has
stopped. If delivery is uncertain, inspect the run before trying a new ID.
The hold persists even when the cancellation response is lost.

Set `receipt_id` to the original command ID in a status GET, POST or `shunt holds`
request to fetch your receipt for that queue. Missing IDs return HTTP 404.
For cancellation, `sent` means Forgejo accepted the request, and
`unconfirmed` means no acknowledgement was recorded. Querying a receipt
never sends a second cancellation. Check Forgejo for the final run state.

## Operator reports

Send these commands to the queue owner with `SHUNT_API_URL` and
`SHUNT_OPERATOR_TOKEN`. Both are read-only and use the repository ACL.
They work without the separate process-wide `SHUNT_EXPLAIN_TOKEN`.

```sh
shunt explain '{"owner":"org","repo":"app","base":"main"}'
shunt dry-run '{"owner":"org","repo":"app","base":"main"}'
```

For HTTP, POST the same JSON to `/api/v1/holds` with `"action":"explain"`
or `"action":"dry_run"`. Explain lists open PRs. Dry-run previews the
next selection without reserving capacity or granting merge permission.

After restoring infrastructure, inspect `outage.id` in `shunt holds`.
To reset the matching pause, use that exact ID in `if_hold`. This is a
separate operator decision. The HTTP action is `reset_budget`.

```sh
shunt reset-budget '{"owner":"org","repo":"app","base":"main","scope":"queue","id":"reset-1","reason":"Runner recovered","if_hold":"<outage.id>"}'
```

## Optional PR commands and events

Set `SHUNT_HOLD_COMMENTS=true` and a strong `SHUNT_WEBHOOK_SECRET`. Use
the managed webhook or subscribe to `issue_comment` on the configured
Forgejo instance. Only newly created, signed PR comments with matching
author and sender are processed. Specify the target branch with `base`
unless the signed webhook includes `pull_request.base.ref` or
`issue.pull_request.base.ref`. All supplied targets must agree with the
current PR. Missing or conflicting targets return HTTP 409 (`target_changed`).
When upgrading, add `base` to comment commands if your webhook omits it.
Upgrade all replicas before resuming comments so forwarded commands also
receive the queue owner's target check.
The same repository access policy applies. Do not put secrets in reasons.

```text
/shunt hold {"base":"main","scope":"pr","reason":"Investigating a regression"}
/shunt unhold {"base":"main","scope":"pr","reason":"Ready for another test"}
```

Use the same JSON fields as HTTP for other scopes, including
`/shunt cancel` and `/shunt cancel-hold`. Omit owner, repo, pr,
action and id. The comment ID identifies the request. Editing or deleting
a comment does not undo an operation.

Set `SHUNT_HOLD_EVENTS_URL` to a trusted HTTPS receiver and
`SHUNT_HOLD_EVENTS_SECRET` to a separate signing secret to receive
JSON events. Verify `X-Hub-Signature-256` as the hexadecimal HMAC-SHA256
of the raw request body prefixed with `sha256=`. The action is in
`X-Shunt-Event` and in the signed body. Events include actor, time, reason
and scope. Cancellation sends an intent followed by a delivery result.
Correlate by queue, actor, id and result. Delivery is best effort with a bounded
buffer. Network errors and 5xx responses without Retry-After get one
immediate retry. Cancellation updates carry a per-decision `sequence`.
Deduplicate by queue, actor, ID, decision time and sequence. Ignore older
sequences on replay. The initial intent and events saved by older versions
omit the sequence. For those events, use the result to distinguish updates
and consult the receipt for the current status.

For at-least-once delivery set `SHUNT_HOLD_EVENTS_DURABLE=true` with the
URL and secret on all replicas. Decisions and pending deliveries commit
together. Each poll schedules up to 32 events per queue on the background
worker. Failure defers that queue until another poll. A restart or takeover
may resend an event before acknowledgement. Undelivered payloads remain
in storage independently of receipt retention, so monitor disk usage and
`hold_delivery_deferred`. A changed URL also receives any outstanding events.

Authorized operators can request `history=true` on status or pass
`"history":true` to `shunt holds`. Pass the returned `next` as `after` until
it is absent. This lists the latest retained receipt per command in chronological
order, oldest first. Ties use the receipt key. Restart at the first page
to pick up concurrent changes. Older cursors finish in key order. Each
history request scans retained receipts. Set retention to bound this cost.

## Helm

For a single replica with persistent storage, set `holds.enabled=true`
and `persistence.enabled=true`. The chart mounts the hold file at
`/var/lib/shunt/holds.db`. Use a different path for local checkpoints.

For shared state, reference an existing Secret with the PostgreSQL DSN.
Leave `config.statePath` empty. For example:

```yaml
replicaCount: 2
postgres:
  existingSecret: queue-database
  key: dsn
holds:
  enabled: true
  quarantineFailures: 3
  resetOnSuccess: true
  retention: 720h
  acl:
    example/project:
      roles: [write]
```

For example, add these settings alongside the `holds` block above to
limit concurrent staging attempts to four and allow two additional
reservations per ordered head set per queue per hour.

```yaml
config:
  maxActiveTests: 4
  retryBudget: 2
```

Enable comments with `holds.comments` and `webhookSecret.existingSecret`.
For signed events set `holds.events.url`, `holds.events.existingSecret`
and `holds.events.key`. Keep credential values out of chart values.
With controls enabled, Shunt requeues a cancelled batch for revalidation
without counting it as a test failure or splitting it.

With automatic cleanup enabled, an empty run list does not confirm
cancellation. Shunt waits for a matching run before replacing the batch.
If a workflow never starts, check the staging branch and workflow settings
before lifting the hold.

### Interrupted cancellation delivery

After 30 seconds without a confirmed response the queue checks the selected
run by ID, staging branch and commit. The receipt reports `cancelled`,
`completed`, `active` or `unknown` at that check. A read error leaves it
pending for the next poll. Shunt never blindly repeats an uncertain POST.
Inspect active or unknown runs before submitting a new command.

## Run now

Use the existing operator ACL and credentials. For Helm, enable `holds.enabled`
with the same persistent store as other controls. Read the window from the
current queue owner. PostgreSQL migration 005 adds the pending_heads column
to preserve pending commit IDs on takeover. Allow the migration to finish
before enabling controls. Older checkpoints do not identify pending heads.
Finish pending work before upgrading or rolling back. The extra column can
remain on rollback.

```sh
shunt holds '{"owner":"org","repo":"app","base":"main"}'
shunt run-now '{"owner":"org","repo":"app","base":"main","scope":"queue","id":"start-1","reason":"Ready for testing","window":"<window.id>"}'
```

For HTTP, POST the same JSON with `"action":"run_now"` to `/api/v1/holds`.
An empty window ID means there is no waiting batch on this replica. A stale
window or competing request returns HTTP 409. Reuse the ID for retries.
The owner rechecks access and normal admission. Only unchanged, eligible
heads from the observed window can start early. Shunt applies the batch limit
after selecting these heads in queue order. New arrivals wait their turn.
The receipt records `linger_ended`, `expired` or `forbidden`. Ending a wait
does not guarantee that staging succeeded. A request processed at or after
the linger deadline expires. Normal ordering and failure handling then
apply. A crash or takeover can discard
the acceleration. Read a fresh window before requesting another start.
Let outstanding requests settle before rolling back to a version without
this command. Back up both stores before changing versions.

By default, a manual staging check that ends in failure or error puts the
tested batch on hold, even for a single PR. Shunt neither splits the batch
nor retries those heads automatically. Other PRs and new commits remain
eligible. Inspect the batch with `shunt holds` and use `shunt unhold` with
scope `batch`, the reported batch name and `if_hold` set to the hold's
`actor/id`. Released heads return to normal scheduling.

Set `SHUNT_RUN_NOW_FAILURE=bisect` (Helm `holds.runNowFailure: bisect`)
to keep normal failure isolation for manual starts. The default is `hold`.
The policy applies at admission and survives restart. It does not change
ordinary batches, cancellations or infrastructure backoff. Finish manual
batches before rolling back to a version without this policy.

## Drain and resume

Use the same operator permissions, Helm settings and API as Run now.
POST with action `drain` or `resume`, or use the CLI.

```sh
shunt drain '{"owner":"org","repo":"app","base":"main","scope":"queue","id":"stop-1","reason":"maintenance"}'
shunt resume '{"owner":"org","repo":"app","base":"main","scope":"queue","id":"resume-1","reason":"maintenance complete","if_hold":"alice/stop-1"}'
```

Read the current `drain` from status. Use its exact actor and ID for
`if_hold`. A mismatch returns 409. A queue hold and a drain can coexist.
Only unhold removes a hold. Only resume removes a drain.

Drain closes fresh admission. Pending heads without a recorded SHA wait for resume.
A pending cancellation keeps its admitted group until confirmation. Existing pending work, retries and split
children follow normal revalidation, test and merge rules. New arrivals,
replacement commits and waiting batches stay outside until resume. A drain persists in the
operator store across restarts and leadership transfers. Upgrade all
replicas before use. Resume drains before reverting to an older binary
that ignores the new field.

Shunt saves admitted heads before the first staging push. With no queue
checkpoint configured, the local hold file records only the admitted groups
and their exact heads for drain recovery. A restart during drain rechecks
eligibility and stages the remaining work again. Finish outstanding work
before switching checkpoint settings, migrating holds or downgrading.
Earlier local hold files cannot recover groups admitted before the upgrade.

## Confirmation

With operator storage enabled, pending manual and automatic cancellations
block replacement staging of overlapping heads. A recovered attempt without
membership data conservatively blocks the queue. The existing reconcile
loop checks after 30 seconds and backs off to eight minutes. No second
cancellation is sent by the confirmation check.

`sent` records acceptance, `active` means still running, `failed` means
still running after ten minutes and `unknown` means missing or unreadable
evidence. The results `cancelled_waiting` and `completed_waiting` mean the
selected run stopped but another workflow on the same staging branch and
commit has no terminal evidence. This also blocks manual resolution of a
purged run. Only `cancelled` or `completed` automatically releases the guard. Check the
run on the forge, stop it there if needed and restore API access for
confirmation. Unholding alone cannot bypass confirmation. Let pending
requests settle before downgrade. Existing Helm and storage settings apply.

If a run was purged, first independently verify it has stopped. An authorized
operator can acknowledge an `unknown` entry from `holds.pending` with
`resolve_cancel` on the same endpoint or the CLI equivalent.

```sh
shunt resolve-cancel '{"owner":"org","repo":"app","base":"main","scope":"queue","id":"check-1","reason":"runner confirmed stopped","run":42,"if_hold":"alice/stop-1"}'
```

Use the original actor/decision ID and run ID. Shunt rechecks absence on
the staging commit and refuses visible runs, failed lookups or changed
decisions. The audit result is `resolved`. With a test limit, this also permits
release of the matching slot once no other runs or cancellations remain. This acknowledges the operator's
confirmation, never sends a cancellation and leaves any hold in effect.

Replaying the original cancellation returns its updated `resolved` receipt.
Event subscribers receive the original cancellation update and the separate
resolution decision. Automatic cleanup (`cancel_auto`) also records intent
before each POST and reports `sent` or `unconfirmed` while awaiting confirmation.

### Interrupted staging push

A crash after recording push intent or a rejected push can leave a reservation
without a run. An empty Actions response alone cannot release it. Before
confirming, stop the old worker and verify independently that the push cannot
complete and no run is active. Use the exact stage from `holds.batches` with
empty members or from `holds.outage.probe`. For a capacity reservation, allow
at least 30 seconds after reservation.

```sh
shunt resolve-stage '{"owner":"org","repo":"app","base":"main","scope":"queue","id":"check-2","reason":"worker stopped and push rejected","stage":"stage-123-1"}'
```

The equivalent action is `resolve_stage`. Operator permissions, audit and
idempotency apply. Shunt checks for an accessible base, an absent stage ref
and no runs. Active batches and pending cancellations cannot be cleared this
way. The next reconciliation checks runs again before releasing capacity.
After a restart or leadership change, interrupted checkpoints appear with
empty members. If the checkpoint recorded a staging SHA, confirmation is
bound to that SHA. A queue removed from discovery before the push boundary
automatically releases its unused probe with the reservation. Rediscovery
still respects the remaining cooldown.
