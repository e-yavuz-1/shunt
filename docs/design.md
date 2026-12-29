# Design

shunt is a small external service that adds a merge queue to Forgejo and
Gitea-compatible forges using their REST APIs. This document describes the
queue algorithm and the forge behavior it relies on.

## Why an external bot (and not a plugin)

Forgejo and Gitea have **no in-process plugin system** and no GitHub App
equivalent — by deliberate design. The supported extension points are the REST
API, outbound webhooks, Actions (CI), and OAuth/OIDC. So a merge queue must run
*outside* the forge and drive it through the API. The consequence: shunt
communicates through commit statuses, PR comments, and branch names rather than
native UI. That's a platform ceiling, not a design choice.

The bot token should be limited to the repositories shunt manages. At minimum,
shunt needs API permission to read PR, timeline, commit-status, and workflow-run
state; manage branch protection for opted-in repos; create or update the
shunt-managed repository webhook when enabled; create source-head statuses;
write outcome/queue comments; restore or cancel scheduled auto-merge; and, via
Git, fetch PR heads and push only `mq/...` staging branches. Current
Forgejo/Gitea branch-protection and repository-hook APIs require repository
admin permission, so the admin grant is scoped by repository rather than
avoided entirely. Store the token in the runtime secret store, not in this
repository.

## Forge mechanics (validated)

These are the facts shunt is built on. Several differ from how GitHub behaves.

1. **Auto-merge is detected from the PR timeline, not the PR object.** The PR
   API object does not expose a pending "merge when checks succeed". Instead the
   issue timeline (`GET /repos/{o}/{r}/issues/{n}/timeline`) contains
   `pull_scheduled_merge` / `pull_cancel_scheduled_merge` events. shunt follows
   the timeline until an empty page or a confirmed collection total, then
   uses the latest transition. A short page or `X-Total-Count` equal to the page
   length does not prove the end of the history. The engine checks the schedule
   again before staging and release.
   Admission reads the schedule without issuing a merge request. If some
   schedule transitions have timestamps and others do not, the scan stops
   with an error. When all timestamps are absent, event IDs determine order.
   After a terminal queue failure, a new schedule must have a strictly later
   timestamp. The built-in client reads all status contexts in one pass per
   decision. It does not reuse that result for the next decision.

2. **A fast-forward does NOT auto-mark PRs merged.** Pushing the base branch to
   a tested staging commit (the classic bors trick) leaves the PRs *open* even
   though their heads are ancestors of the base. So shunt does not fast-forward.
   After a passing batch, shunt sets `merge-queue` to `success` on the first PR.
   The forge's scheduled auto-merge worker pins that head SHA, rechecks merge
   requirements, uses the method selected when auto-merge was enabled, and
   records the merge. shunt waits until the PR is reported merged before
   releasing the next one.

   Forgejo 15 and 16 use this same status-triggered worker. If the worker
   consumes a schedule but leaves the PR open, shunt blocks the status, restores
   the schedule, and requeues the PR for a fresh test.

3. **The required status check is the gate.** With branch protection requiring
   the `merge-queue` status, a PR merge is rejected
   (`405 "Not all required status checks successful"`) until shunt sets that
   status — which it only does after a batch passes. Direct pushes are restricted
   separately, and shunt is not granted direct-push access to the base branch.
   The bot must have repository admin permission, not only write permission,
   because Forgejo/Gitea require admin access for the branch-protection API shunt
   uses to read and reconcile this rule.

4. **CI result is the Actions run `status`.** Forgejo Actions don't publish a
   pollable commit *status*; shunt reads the newest matching workflow run from
   `GET /repos/{o}/{r}/actions/runs`, matched on `(commit_sha, prettyref)`, and
   uses that run's aggregate `status` (`success` / `failure` / `running` / …).
   Gitea identifies the same push by `(head_sha, head_branch)` and reports its
   `conclusion` once `status` is `completed`. Only the latest attempt of each
   matching push workflow counts. Skipped work can accompany a success, but
   a gate containing only skipped work cannot release a batch. Gitea runs require an
   event. Forgejo runs and legacy tasks can rely on branch and SHA when
   all matching rows omit events.
   Shunt filters runs locally even when the server ignores `head_sha`.
   On a first-page 400 or 422 it retries at 50 rows, then without the
   filter if rejected again. Overlap or incomplete staging identity blocks
   release. A count larger than the first page must stay consistent. When
   the count equals the first page size, shunt reads through an empty
   page, even for a single filtered run. The same applies when counts
   are absent. The built-in client
   reads the verdict and run link from the same listing. When that run has
   no link, shunt links to the staging commit.
   A malformed run blocks release unless it belongs to another head or ref.
   This is intentionally run-level instead of task-level: Forgejo creates
   dependent job rows lazily, so a multi-job workflow can briefly show every
   materialized task as green while later jobs are not even present yet. shunt
   falls back to `GET /repos/{o}/{r}/actions/tasks` only when the run endpoint is
   unavailable on older compatible forges. Scope your gate workflow to
   `push: [mq/**]` so per-PR merges to the base don't re-trigger it.

## The algorithm

State, per `(repo, base)`:

- `pending [][]int` — a work queue of **candidate batches** (each a list of PR
  numbers, in order).
- `active` — candidates currently being tested (PRs + staging branch + SHA).
- `lingerSince` — when the idle engine first saw ready PRs while the optional
  batch-accumulation window was active.

The engine has a checkpoint boundary around that state: when configured with its
consumer-side `CheckpointStore`, it loads one queue snapshot before the first
reconcile tick, saves after each tick that leaves queue work in progress, and
deletes the snapshot once the queue is idle. The production command can use
bbolt with `SHUNT_STATE_PATH` or Postgres with `SHUNT_POSTGRES_DSN`; otherwise
releases keep the historical process-local state.

When Postgres is configured, each `(owner, repo, base)` must first acquire its
durable queue lease before loading a checkpoint or calling the forge. The lease
is renewed at the start of each reconcile and, after a quarter of the TTL,
between PRs and requests made by the built-in forge client. Each work window ends at half the TTL. A renewal must
finish within the previous window or the worker stops. A single slow request
or Git operation still has to fit in the remaining window. After a polling gap,
Postgres renews an expired lease in place only if its holder ID still matches.
Use a unique holder ID for each process. On takeover, the new holder drops
process-local queue and comment caches, then reloads the
durable checkpoint. Restored active batches are re-staged, as on process
restart. bbolt and in-memory state are single-process options and do not
coordinate replicas.

The built-in client requests 100 open PRs per page. If the first request
returns HTTP 400 or 422, it retries at 50 and remembers that limit for the
client lifetime. Each scan starts from page one.

Each `Reconcile()` tick advances one step. Ticks are driven by relevant
Forgejo/Gitea webhooks when available, with `SHUNT_POLL_INTERVAL` as the
backstop so a missed webhook only delays progress:

```
for active candidate whose earlier candidates are resolved:
    if any active PR head changed:
        abandon staging branch; requeue active PR numbers; restage immediately
    status = RunStatus(active.staging_sha, staging_branch)
    success            -> release/observe active.prs in order
                          requeue later speculative runs when base advances
    failure            -> bisectOrBounce(active)
    running/unknown    -> wait

while active count < bisection fan-out:
    if pending empty:
        ready = ready auto-merge PRs
        if ready empty: clear linger; return
        if batch_linger > 0 and (batch_target == 0 or ready below batch_target)
           and window not expired:
            remember first-ready time; return
        pending = [[ ready ]]              # re-seed
        clear linger
    cand = pending.pop_front()
    prs  = resolve(cand)                 # drop closed / no-longer-auto-merge
    staging_branch = fresh "mq/<base>/staging-*" ref
    sha, conflictPR = BuildStaging(base, staging_branch, prs)
    if conflictPR and conflictPR is first:
        bounce(conflictPR); requeue(items after conflictPR); return
    if conflictPR:
        prefix = items before conflictPR
        suffix = conflictPR and following items
        requeue(prefix, suffix)           # prefix keeps its queue position
        return
    active += { prs, staging_branch, staging_sha, base_generation }
```

`SHUNT_BATCH_LINGER` and `SHUNT_BATCH_TARGET` only apply when seeding the first
candidate batch from the ready queue. Bisection candidates already in `pending`
start immediately. A linger duration of `0` preserves form-immediately behavior;
with a non-zero duration, shunt waits until either the target count is reached or
the window expires. These knobs have process-wide defaults and can be overridden
per repository with `.shunt.yml`.

`SHUNT_BISECT_FANOUT` caps concurrent bisection staging runs per queue. A value
of `1` preserves serial bisection. Every staging attempt uses a fresh immutable
branch such as `mq/main/staging-<timestamp>-<sequence>`, so the gate workflow must
keep matching `mq/**`.

The built-in Git stager pins the fetched heads and records the starting
commit. A failed fetch is retried without treating the PR as a merge conflict.
The built-in stager clones only the base branch and limits staging to 15
minutes or the caller's earlier deadline. A timeout is an infrastructure
error, not a PR conflict.

`land` releases only the first remaining PR. A commit status applies to every
PR sharing that head, even across target branches. Shunt skips shared heads
at admission and checks all open PRs again before publishing success.
When a released head changes, one scan checks ownership of the old head.
The new head is checked separately after any write.
If another PR inherits a released head, the built-in client marks its own
success pending on the next check. It matches the queue context, successful
result, description and staging URL before writing. This also applies when
loading a saved active batch. Restore renews the lease between saved heads
and withdraws grants it owns for unmerged PRs before discarding the old
staging identity. It preserves the schedule so a fresh test can proceed.
If the forge loses a timeout response, shunt checks the recorded block
before retrying recovery. After each shared-head scan during timeout
recovery, shunt checks that the release or its block still belongs to
this attempt before writing. A forge that merges before the next check
cannot be stopped by polling. Use distinct heads for independent releases.
The built-in client checks every branch. Embedded `mq.ForgeClient` hosts
continue to list PRs for the configured base only.

A merge advances the batch only when Shunt released that PR in this attempt
and the forge reports the tested head and target branch. The built-in Git
stager also pins the fetched heads and records the starting commit. Each
native merge must have that commit (or the preceding native merge) as its
first parent. Shunt reads the staging result immediately before and after
one final scan of open PRs for shared heads. It then refreshes the PR and
schedule. The built-in client reads the base tip before granting success.
A pending rerun waits. A superseded success or changed base sends the
remaining PRs through staging again. Each check can miss changes after its
last read, including a new PR sharing the head during the second gate read.
The forge offers no atomic snapshot across those requests and the merge.
Protect the target branch against out-of-band changes.

If the forge reports a merge before its first parent is visible, shunt
retries verification until the original merge timeout. It still checks
for other PRs sharing the head. A different first parent or missing
evidence at the deadline sends the rest back for a fresh test.
Hosts using the public `mq.Stager` interface supply only the staging tip,
so the first-parent check does not apply there.

Embedded clients can implement `mq.CommitStatusWithTarget` to supply the
staging URL with the latest status. When revoking a queue success with no
target URL, shunt returns an error and keeps the release pending verification.
Supply the status target or supersede the success on the forge to unblock
recovery. A different staging URL identifies a foreign grant, which shunt
leaves untouched during revocation. Admission skips a head with an outstanding
queue success (even with a missing link on target-aware clients) until the forge merges it or the status is superseded.
Other heads remain eligible, including when an unidentified grant arrives
after staging but before shunt has tried to release the PR.

Terminal outcomes are also written back to source PRs:

- landed PRs get a durable outcome comment with the staging commit/run link;
- bounced PRs get auto-merge cancelled, a source-head `failure` status for gate
  failures or `error` for staging/infrastructure failures, and an updated
  rejection outcome;
- skipped/requeued PRs get an `error` status plus a comment explaining why they
  were not landed.

Forgejo's PR API does not expose a reliable "mergeable" flag (`mergeable: true`
holds even for approval-blocked PRs), so shunt cannot reject a never-mergeable
PR at admission via that field alone. Instead, shunt consults the base-branch
protection rule directly: `readyNumbers` reads the protection config once per
admission pass and, when the rule requires approvals or blocks on reviews, the
PR's review list. Insufficient approvals, live official changes requested or
outstanding official review requests can block admission under these rules.
The built-in client selects the first matching rule in the forge's ordered
branch protection list. Plain branch names ignore case. In patterns, `*` and
`?` match within one path segment and preserve case. Unsupported patterns
(such as `**`, character classes, alternation or escapes) stop the lookup.
Topic discovery checks the ordered list even when the exact rule needs no
edits. It refuses to shadow or edit an effective shared rule. Single-repository
mode leaves base protection to the operator. The built-in client requires
HTTP 200 for API reads so a partial response (HTTP 206) cannot establish
eligibility.
Admission, retries and release wait if the list is unavailable (including
HTTP 404), no rule matches, or the effective rule does not explicitly require
the configured queue status. Each other required status must succeed on the
current head. Status names are exact. A `*` is literal, not a wildcard. Embedded clients can supply checks through
`mq.BranchProtectionWithChecks` without changing existing `mq.ForgeClient`
implementations. If the combined lookup fails, admission waits.
Shunt rechecks statuses and reviews before staging (including retries) and
before releasing each PR to native auto-merge. A blocked PR stays scheduled
and can re-enter on a later poll. If a check blocks release, shunt retests
the remaining PRs without it. On retry, a missing PR (HTTP 404) is dropped
only when the open PR list also omits it. A failed lookup otherwise keeps
the candidate pending. Required status checks follow advertised pages and
search beyond short pages for missing contexts. When restoring a timed-out
merge fails, only the remaining PRs re-enter staging directly. The timed-out
PR needs a newer schedule event after a failed restoration or a bounce.
An open PR whose detail response omits the base branch keeps its candidate
pending until the target can be verified.

Approval semantics mirror Forgejo's merge gate: approvals must be
official, non-dismissed, and (when `ignore_stale_approvals` is set) non-stale.

If a success write returns an error, the running worker still checks for
shared heads and schedule changes. An ambiguous write cannot prove a merge.
When the schedule is withdrawn or the PR closes without merging, the worker
retries failed revocation of its own success before dropping the batch.

During release, shunt renews its lease between validation steps. After a
partial timeout recovery, the active worker retries the interrupted step
without granting success again. After restoring a consumed schedule it pins
the first observed event, even if the first read failed. The forge does not
identify the new event in the write response. If a timeout write fails, shunt only retries
it against the original success record. Before cancelling after repeated
timeouts, it checks that its block still applies. On restart an unresolved
terminal status may require a fresh schedule.

Before cancelling a rejected PR, shunt checks that the same schedule
is still active, then checks for a release granted during the timeline
read. The built-in client compares timeline event IDs. Embedded clients
supply the transition time. If a timeout involves a shared head with
no recorded release in this attempt, shunt leaves the status untouched
until the head is unique. A forge can still change between the last read
and the write.

Separately, a PR whose scheduled native merge still does not complete within
`nativeMergeTimeout` (5 minutes) accumulates a strike keyed by its head SHA.
After `mergeStrikeCap` (2) consecutive timeouts on the same head, shunt
bounces the PR via the normal bounce path — cancelling auto-merge, posting a
terminal "Bounced from merge queue" outcome — so an approval-blocked,
changes-requested, or conflicted PR leaves the queue instead of being requeued
forever. This is the belt-and-suspenders for PRs that become unmergeable after
admission (e.g. a review lands while the PR is already staged). A successful
merge clears the strike; a head change restarts the count. The first timeout
still requeues and restores the schedule (a slow-but-healthy merge gets one
retry); only the second consecutive timeout on the same head terminates the PR.

Queue status and outcome comments use separate hidden markers. The queue status
comment is posted while shunt acknowledges an auto-merge request held for batch
linger, or when the PR begins testing, and is then updated as the PR is queued,
retried, or tested. A durable outcome comment records a landing, rejection, skip, or
recovery, so a PR can have one comment of each type. Repeated reconciliation updates
the matching comment instead of adding another.

If sticky queue comments are enabled, terminal outcomes update the sticky comment
too. Intermediate multi-PR batch failures are not broadcast to every source PR;
bisection first isolates the terminal culprit so innocent PRs are not blamed or
spammed. `bisectOrBounce`:

```
nums = active.prs
if len(nums) == 1:  bounce(nums[0])                      # the culprit
else:               mid = len/2
                    pending.push_front(nums[:mid], nums[mid:])   # test first half next
```

Because candidates are just lists of PR numbers and staging is always rebuilt
from the *current* base tip, a successful sub-batch that advances the base is
handled safely: any later speculative staging run from the old base generation is
abandoned and re-queued, then re-staged before it can land.

The same preflight protects active batches from PR updates. While a gate is
running, shunt rechecks every open PR head before accepting the result. During
landing, it rechecks each PR immediately before release. A changed head is
re-queued for fresh staging. A pull-request webhook wakes this path promptly;
polling remains the backstop for missed webhook deliveries.

The neutral `checkpoint` package defines the snapshot DTOs. The engine owns the
consumer-side store interface, and the concrete bbolt implementation lives in
the more specific `checkpoint/bolt` package. Restored active batches are
conservatively re-queued for fresh staging instead of resuming an old staging
branch/run, so shunt does not release additional PRs from a result that may now
be stale. On completion the built-in client retains protected or moved staging refs
and logs a warning if it cannot read protection or the branch tip. On restore it retires a
generated staging branch only if it is unprotected and its tip still matches
the checkpoint. Restore failures leave the checkpoint available for retry.
Reserve the staging namespace for shunt. The forge reads and deletes a branch
in separate requests.
A PR released before the restart may still finish through the forge;
it was released only after a passing batch, and the remaining PRs are re-staged
on the resulting base. The production command wires the default bbolt
implementation when `SHUNT_STATE_PATH` is set. That store persists one snapshot
per `(owner, repo, base)` and keeps the binary static/CGO-free;
operators should place the database on persistent storage if they want queue
state to survive pod replacement or host reboots.

### Worked example

Four ready PRs `[1 2 3 4]`, where `3` is broken:

```
test [1 2 3 4]  -> fail  -> bisect [1 2] [3 4]
test [1 2]      -> pass  -> merge 1, 2
test [3 4]      -> fail  -> bisect [3] [4]
test [3]        -> fail  -> bounce 3            (culprit isolated)
test [4]        -> pass  -> merge 4
```

`1, 2, 4` land; `3` is bounced with a failed source-head status, auto-merge
cancelled, and a comment linking to the failing staging run/commit. Five CI runs
instead of four per-PR runs, but the common all-green case is a single run.

For staging conflicts, the split point is the PR that failed to apply:

```
stage [1 2 3] conflicts applying 2 -> queue [1] then [2 3]
test [1] passes and lands          -> [2 3] is re-staged on the new base
stage [2 3] still conflicts at 2   -> bounce 2, queue [3]
```

If `[1]` fails or is skipped and does not land, `[2 3]` is instead retried
against the unchanged current base, so `2` can still pass.

The default test suite includes a local burn-in scenario for this path. It uses a
temporary real git repository, the production git staging implementation, and a
test forge adapter to stage a multi-PR batch, fail the batch gate, bisect to the
bad PR, bounce it, and land the good PRs.

## Correctness

- **Nothing lands un-tested.** Branch protection blocks merges without the
  `merge-queue` status, which only shunt sets, and only after a green staging
  run that *included that exact PR*.
- **Innocent PRs survive a bad batch.** Only a PR that fails in a size-1 batch is
  bounced; everything else is re-tested in a sub-batch and merged.
- **Interaction failures** (A and B each pass alone but fail together) are
  attributed to whichever is tested second on top of the other — equivalent to
  bors, and acceptable in practice.
- **Staging conflicts preserve queue order.** If PR `B` conflicts after earlier
  PR `A` in the same candidate, shunt tests `A` first and retries `B` only after
  the real base reflects whether `A` landed. If `A` does not land, `B` can still
  pass on the unchanged base; if `A` lands and `B` is now first and still
  conflicts, `B` is bounced. A conflict on the first PR in a candidate means
  that PR conflicts with the current base, so it is bounced and the remaining
  suffix is re-queued.
- **Parallel bisection preserves ordered landing.** Later speculative subtrees may
  run before earlier ones finish, but their results cannot land or bounce ahead of
  lower-numbered candidates. If an earlier successful candidate advances the base,
  later speculative branches are discarded and re-staged on the new base before
  any PR lands.
- **The forge owns the final merge.** shunt tests the integration tree, then
  releases PRs to scheduled auto-merge one at a time. The worker pins the
  released head SHA and preserves the method selected on the PR. If shunt must
  recreate a consumed schedule after a failed native merge, it uses
  `SHUNT_MERGE_STYLE` as the fallback. Keep
  "block on outdated branch" disabled so the queue, not per-PR freshness checks,
  decides when a tested PR can land.
- **Crash safety.** By default, state is still in-memory; a restart re-derives
  the queue from open auto-merge PRs. It may repeat a staging run; a PR already
  released to the forge may finish while shunt restarts.
  With `SHUNT_STATE_PATH`, shunt persists the pending frontier, linger state,
  bisection counters, and active batch metadata in bbolt. Active batches are
  re-staged after restore so no additional PR is released from a pre-restart
  result that may have been invalidated by a base change.

## Observability

The same HTTP listener serves `/healthz`, `/metrics`, `/status`, and `/webhook`.
`/webhook` accepts Forgejo/Gitea events and wakes reconciliation for auto-merge,
pull-request, review, status, and push activity. A buffered wake channel coalesces
bursts so several webhook deliveries schedule one prompt reconcile; the polling
timer remains the correctness backstop.

When `SHUNT_WEBHOOK_URL` is set, shunt uses the same repository-admin token it
already needs for branch protection to create or update a matching repository
webhook for each managed repo. Hooks with different URLs are left alone; shunt
only manages a Forgejo/Gitea JSON webhook whose URL matches the configured
listener URL.

Metrics are Prometheus text format, intentionally dependency-free and
process-local: they are scoped per managed `(owner, repo, base)` queue and cover
queue depth, active batch presence, oldest queued PR age, batches started, PR
merges, bounces, staging conflicts, reconcile errors, terminal gate outcomes,
and time-in-queue histograms for PRs that merge, bounce, or drop out of the
in-memory queue. They reset on restart, so queue-age and time-in-queue
observations start when the current process first observes a PR; persisted
metrics history remains a roadmap item.

Four new histograms were added to sharpen operational visibility (see
[Observability contract](#observability-contract) below for bucket choices):

- `shunt_linger_seconds` — duration of the batch-linger window from when the
  first ready PR appeared until the batch was formed.
- `shunt_gate_seconds{outcome}` — duration of a gate run from batch staging
  until a terminal outcome; labelled by outcome for P50/P99 split.
- `shunt_native_merge_seconds` — time from releasing a PR to the forge
  auto-merge worker until the PR was observed merged.
- `shunt_reconcile_seconds` — wall-clock time spent in one `Reconcile` call
  per queue.

No PR-number or other high-cardinality labels are added to these histograms.
Labels remain `{owner, repo, base}` (plus `outcome` for the gate histogram).

The JSON status endpoint complements those counters with safe queue membership:
owner, repo, base, depth, active/pending PR-number batches, and active-batch
presence. `/status.html` renders the same data for humans. Both omit staging
SHAs and credential-adjacent runtime configuration.

Three additive fields were added to the per-queue JSON object (consumers that
only read the old fields are unaffected; `active_batches` and `pending_batches`
remain `[][]int`):

- `active_batch_states` — per-active-batch phase detail:
  `{prs: []int, phase: string, phase_since: RFC3339}`. Phases:
  - `waiting_gate` — batch staged, gate test running.
  - `waiting_merge` — gate passed, releasing PRs to forge auto-merge.
  - `bisecting` — batch is a bisection sub-batch (gate test running on a split
    candidate).
- `linger_since` — RFC3339 timestamp of when the current batch-linger window
  opened; absent (`null`) when the queue is not lingering.
- `config` — safe resolved configuration subset:
  `{config_source, base, merge_style, max_batch, batch_linger, batch_target,
  bisect_fanout}`. `config_source` is `"repo"` when a `.shunt.yml` was found,
  `"default"` otherwise. Sensitive fields (`token`, `bot_email`, `instance_url`,
  `webhook_secret`, `lease_holder_id`) are intentionally excluded.

When `SHUNT_QUEUE_COMMENTS=true`, shunt also keeps one sticky status comment on
each queued PR and updates terminal queue outcomes there.

## Observability contract

### Phase set

The engine tracks a durable per-active-batch phase across `Reconcile` ticks.
Only phases observable *between* ticks are modelled; transient states within a
single call are not. Phases:

| Phase | Condition |
|-------|-----------|
| `waiting_gate` | Batch staged; gate test running (`outcome == ""`). |
| `waiting_merge` | Gate passed (`outcome == "success"`); releasing to forge auto-merge. |
| `bisecting` | Batch is a bisection sub-batch; gate test running. |

Queue-level `linger_since` (not per-batch) is non-nil while `BatchLinger > 0`
and the queue is accumulating PRs but has not yet staged a batch.

### New histogram buckets

| Histogram | Buckets (seconds) |
|-----------|-------------------|
| `shunt_linger_seconds` | 1, 5, 10, 30, 60, 120, 300, 600, 1800 |
| `shunt_gate_seconds` | 60, 300, 900, 1800, 3600, 7200, 21600, 43200, 86400 |
| `shunt_native_merge_seconds` | 10, 30, 60, 120, 300, 600, 1800 |
| `shunt_reconcile_seconds` | 0.01, 0.05, 0.1, 0.25, 0.5, 1, 5, 10, 60 |

### Safe config subset

The `/status` `config` object exposes: `config_source`, `base`, `merge_style`,
`max_batch`, `batch_linger`, `batch_target`, `bisect_fanout`. Excluded:
`token`, `instance_url`, `public_url`, `webhook_secret`, `bot_user`,
`bot_email`, `staging_branch`, `lease_holder_id`, `status_ctx`.

## Running against a real instance (safely)

1. Create a disposable repo and a bot account with a token that has repository
   admin permission.
2. Protect the base branch: require the `merge-queue` status, restrict direct
   pushes, and turn **off** "block on outdated branch". Do not add the shunt bot
   to the base branch's push allow-list.
3. Optionally set `SHUNT_WEBHOOK_URL` so shunt configures the repository webhook
   itself.
4. Add `examples/mq-gate.yml` as `.forgejo/workflows/mq-gate.yml`.
5. Open a PR, enable "Merge when checks succeed", and run shunt with
   `SHUNT_REPO=owner/disposable-repo`. Watch it stage, gate, and land. Introduce a
   failing PR to watch a batch bisect.

Delete the disposable repo afterwards.
