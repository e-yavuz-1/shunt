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
   `pull_scheduled_merge` / `pull_cancel_scheduled_merge` events. shunt scans all
   pages and uses the latest transition. Some servers report the page length
   in `X-Total-Count`. When the first count equals the number of events on that
   page, shunt reads on even if the page is short. This check is independent
   of `SHUNT_STRICT_PAGINATION`. A newer terminal `merge-queue` status
   invalidates an orphaned schedule event left behind by a failed native merge.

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
   This is intentionally run-level instead of task-level: Forgejo creates
   dependent job rows lazily, so a multi-job workflow can briefly show every
   materialized task as green while later jobs are not even present yet. shunt
   falls back to `GET /repos/{o}/{r}/actions/tasks` only when the run endpoint is
   unavailable on older compatible forges. If the first task page rejects a
   limit of 100 with HTTP 400 or 422, shunt retries at 50. Gitea runs require
   an event. Forgejo runs and legacy tasks may rely on branch and SHA when
   all matching entries omit event information. Scope your gate workflow to
   `push: [mq/**]` so per-PR merges to the base don't re-trigger it.

Before deleting an unprotected staging branch, shunt checks that its tip
still matches the staged commit. This also applies to checkpoint cleanup.
Reserve the staging namespace for shunt. A forge can change the branch
between the tip check and deletion.

## The algorithm

State, per `(repo, base)`:

- `pending [][]int` — a work queue of **candidate batches** (each a list of PR
  numbers, in order).
- `active` — candidates currently being tested (PRs + staging branch + SHA).
- `lingerSince` — when the idle engine first saw ready PRs while the optional
  batch-accumulation window was active.

The engine saves queue state through `CheckpointStore`. It loads one snapshot
before the first reconcile. It saves work after each reconcile. It deletes the
snapshot when the queue is idle.

bbolt is the recommended local durable store. Set `SHUNT_STATE_PATH` to use
bbolt. Set `SHUNT_POSTGRES_DSN` to use Postgres. Postgres is a supported store
for replicas that need a shared queue lease. Without either setting, queue
state exists only in the process.

A Postgres replica acquires its queue lease before it loads state or calls the
forge. The daemon renews the lease every third of its term during long
reconciliations and between polls, including time spent visiting other queues.
Removing a queue stops renewals. Each new poll verifies ownership before acting.
A replica that does not hold the lease does not act.
A replica that acquires the lease clears its local queue and comment state. It
then loads the durable checkpoint. bbolt and in-memory state support one
process only.

On shutdown, the daemon stops scheduling polls and allows the current pass up
to 20 seconds to finish and checkpoint before canceling it. Forced termination
can still interrupt a pass.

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
    sha, conflictPR = BuildStaging(base, base_anchor, staging_branch, prs)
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
branch such as `mq/main/staging-<run>-<attempt>-<path>`, so the gate workflow must
keep matching `mq/**`.

`land` releases one PR at a time. Shunt checks the head, target and first
parent before advancing. If the forge reports a merge before it can return
its parent, shunt keeps checking for shared heads until the original
five-minute deadline. Missing evidence at that deadline or a different
parent sends the remaining PRs back for a fresh test. With tree verification
enabled, Git must supply the parent and tree or the queue goes on hold.

The built-in forge client leaves a linkless approval posted during testing
untouched. Only stateless embedded adapters can recover legacy approvals
on timeout. The approval must predate both the schedule and the merge
phase. A missing or ambiguous timestamp cannot prove delivery.

Shunt records terminal outcomes on source PRs.

- landed PRs get a durable outcome comment with the staging commit/run link;
- bounced PRs get auto-merge cancelled, a source-head `failure` status for gate
  failures or `error` for staging/infrastructure failures, and an updated
  rejection outcome;
- skipped/requeued PRs get an `error` status plus a comment explaining why they
  were not landed.

Forgejo's PR API does not expose a reliable "mergeable" flag (`mergeable: true`
holds even for approval-blocked PRs), so shunt cannot reject a never-mergeable
PR at admission via that field alone. Instead, shunt consults the base-branch
protection rule directly from the `/branch_protections` list (one request: the
list endpoint returns all rules in merge-gate priority order and ignores paging
parameters), selecting the first rule whose `rule_name` matches the branch by
Forgejo's rule matching (`EqualFold` for plain names; for `*`/`?` globs `/` is a
separator so neither crosses it) and failing closed on a list or matching error
rather than treating an error as an unprotected branch. Rules using glob
character classes, alternation, escapes, or `'**'` super-globs are not supported
by the fork and fail closed with an error. Forgejo's `/branches/{branch}/protection` path is
parsed as a branch named `{branch}/protection` and 404s, so it is never used.
Shunt reads the rule once per admission pass and checks the PR's review list
and, when `enable_status_check` is set, its commit statuses on the PR head
(latest by per-commit status index per context, paginated across the full
status list). A PR barred by the rule — insufficient official approvals, a live
official changes-requested review, an outstanding official review request, or
a required status context missing or not `success` — is refused entry to the
queue entirely (no staging, no CI run). Shunt excludes its own `status_context`
status from required-status matching (even when a wildcard pattern also matches
it) so shunt's own `pending` or `error` status never deadlocks admission. In
status contexts `*` crosses `/` and `?` matches one rune, and every matching
non-shunt status must be `success`. The rule is only consulted when it actually
gates on something: a repo with no protection rule, or a rule without review or
status requirements, admits PRs unchanged. Approval semantics mirror Forgejo's
merge gate: approvals must be official, non-dismissed, and (when
`ignore_stale_approvals` is set) non-stale.

The same admission gate runs in three places so unmergeable PRs cannot slip in
after admission: `readyNumbers` (new candidates), `resolve` (requeued and
bisected candidates, including after a native-merge timeout), and the `land`
preflight before each PR is released. A candidate `resolve` drops for a gate
block is dropped from the batch regardless of whether its best-effort
`merge-queue: pending` status annotation succeeds (a failed status POST never
holds the queue head).
If a PR loses its approval or turns a required check red while its batch is
being tested, `land` does not release it into a doomed native merge and does not
land later PRs from a staging tree that contained it: it sets `merge-queue` to
`error` on the blocked PR and requeues the remaining PRs for a fresh staging
run without it. A PR left with auto-merge scheduled can be picked up by a future
`readyNumbers` pass once it satisfies the gate again.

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

Some forges repeat the full comment list for every page. By default, shunt
stops at the reported total when there is no next link. Strict pagination
still requires an empty final page. Missing or duplicate comment IDs stop
the update before any write.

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

Each bisection root uses one fixed base commit. Shunt builds each root child
on this base commit. The exact gate key includes the base commit, merge style,
and ordered PR heads. Shunt discards a speculative result when its exact key no
longer matches the ordered frontier.

Shunt checks each active PR head before it accepts a gate result. Shunt checks
again before it releases a PR. A changed head starts fresh staging. A pull
request webhook starts this check early. Polling starts the check if a webhook
is missed.

The `checkpoint` package defines the snapshot types. The engine owns the store
interface. The `checkpoint/bolt` package provides the bbolt store. On restart,
Shunt resumes an active staging attempt only when its stored evidence is valid.
Otherwise, Shunt derives fresh queue work and cleans up only unprotected
staging branches whose tips still match. A PR released before restart can
still merge through the forge. During tree verification, if the checkpoint
only records an intent, Shunt saves confirmed delivery before withdrawing
a shared approval. A later read failure can then be retried without losing
the evidence for that merge.

The bbolt store saves one snapshot for each `(owner, repo, base)` queue. The
store keeps the binary static and free of CGO. Use persistent storage when queue
state must survive host or pod replacement.

### Worked example

Four ready PRs `[1 2 3 4]`, where `3` is broken:

```
test [1 2 3 4]  -> fail  -> bisect [1 2] [3 4]
test [1 2]      -> pass  -> keep result until isolation completes
test [3 4]      -> fail  -> bisect [3] [4]
test [3]        -> fail  -> isolate 3
test [4]        -> pass
finalize in order       -> merge 1, 2, bounce 3, merge 4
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
  bisection counters, and active batch metadata in bbolt. Shunt resumes active
  batches after validating the saved evidence. Invalidated work is rediscovered
  against the current base.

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
