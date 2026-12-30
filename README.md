# shunt

<p align="center">
  <img src="docs/assets/shunt-punter.png" alt="A Go gopher punting a queue of boxes down a canal" width="420">
</p>

**A merge queue for [Forgejo](https://forgejo.org/) and Gitea: batch the stack,
test once, and bisect only when the batch fails.**

[![CI](https://github.com/rbtr/shunt/actions/workflows/ci.yml/badge.svg)](https://github.com/rbtr/shunt/actions/workflows/ci.yml)
[![Go Report Card](https://goreportcard.com/badge/github.com/rbtr/shunt)](https://goreportcard.com/report/github.com/rbtr/shunt)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](LICENSE)

shunt keeps a protected branch green without testing every pull request one at a
time. It rolls ready PRs into a batch, tests the **whole batch in one CI run**,
and — only if that run fails — uses binary-search **bisection** to land the good
PRs and bounce the bad one. You get a self-hosted merge queue with a cheap common
path and a precise failure path.

Enable *Merge when checks succeed* to join the queue. No comment is required.
Operators can optionally enable [signed PR commands](docs/holds.md) to hold,
resume or cancel work. These commands do not grant merge permission.

---

## Why

Per-PR required checks don't keep `main` green — two PRs that each pass alone can
break together once both land. The usual fix, a merge queue, tests each PR
against the state it will actually merge into. GitHub's does this by
speculatively testing stacks **in parallel**, which burns CI minutes. shunt
instead tests the **entire batch at once** and only pays for bisection when
something is actually broken:

- **Green path:** N PRs, **1** CI run.
- **Red path:** A full binary split of N PRs takes up to 2N−1 runs before retries or base changes.

For a repo that's green most of the time, that's dramatically less CI than
per-PR or speculative queues — and it lets you move an expensive suite (big
end-to-end / visual tests) from *every PR* to *once per batch*.

## How it works

Per `(repo, base-branch)`, whenever a relevant webhook arrives (with the poll
interval as a backstop):

1. **Find the queue** — open PRs with auto-merge enabled (detected from the PR
   timeline; Forgejo doesn't expose this on the PR object).
2. **Stage** — create a fresh `mq/<base>/staging-*` branch from the base tip and
   merge each PR's head into it. A staging conflict splits the candidate at the
   conflict point so earlier PRs keep their place.
3. **Gate** — pushing the staging branch triggers your `on: push: [mq/**]`
   workflow. shunt reads that run's status.
4. **Resolve:**
   - **pass** → release one PR by setting its required `merge-queue` status,
     wait for the forge's scheduled auto-merge to finish, then release the next.
   - **fail, 1 PR** → bounce it (cancel auto-merge + comment).
   - **fail, >1 PR** → split in half and test sub-batches, up to the configured
     bisection fan-out. A failed test can reflect an infrastructure fault.
     By default a singleton may also bounce after a cancelled, errored or missing gate.

**Before upgrading or scheduling PRs** in single-repo mode, require the exact `merge-queue`
status (or your configured context) on the base branch and restrict direct
pushes. Topic mode sets up this protection on discovery. In both modes shunt
checks the effective rule at admission and before release. Missing or disabled
protection pauses new tests and releases until restored (`base_protection_missing`).
A wildcard alone is insufficient. Only the forge can prevent an unprotected
branch from merging scheduled PRs on its own. See [`docs/design.md`](docs/design.md).

## Quickstart

shunt needs a dedicated **bot account**, access only to the repositories it
manages, a token with the repository permissions described in
[Security posture](#security-posture), and direct-push access to its `mq/...`
staging branches. The bot does not need direct-push access to the base branch.
Current Forgejo/Gitea branch-protection APIs require repository admin access
even for read requests, so the bot must have that permission on managed
repositories to keep the required `merge-queue` gate in place.

```sh
make build

SHUNT_INSTANCE=https://forge.example.com \
SHUNT_TOKEN=<bot-token> \
SHUNT_TOPIC=merge-queue \
./shunt
```

That runs in **multi-repo mode**: every repo tagged with the `merge-queue` topic
is discovered and managed automatically. For a single repo, set
`SHUNT_REPO=owner/repo` instead of `SHUNT_TOPIC`.

## Opting a repo in

1. Add the **`merge-queue` topic** to the repo. shunt configures its branch
   protection on first sight (require the `merge-queue` status, restrict direct
   pushes, and allow the bot to push only staging branches).
2. Add a gate workflow scoped to the staging branches —
   [`examples/mq-gate.yml`](examples/mq-gate.yml) (`on: push: [mq/**]`). This is
   where your full suite runs, once per batch. On Codeberg's hosted Actions
   runners, set `runs-on` to `codeberg-tiny`, `codeberg-small`, or
   `codeberg-medium`; otherwise use a matching self-hosted runner.
3. Enable **"Merge when checks succeed"** on an approved PR.

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `SHUNT_INSTANCE` | — (required) | Direct HTTP(S) forge base URL, e.g. `https://forge.example.com`. API redirects are rejected. |
| `SHUNT_TOKEN` | — (required) | Bot API token; see [Security posture](#security-posture) |
| `SHUNT_LOG_LEVEL` | `info` | Minimum log level for all daemon components. Accepts `debug`, `info`, `warn`, or `error` (case-insensitive). Invalid levels stop startup. |
| `SHUNT_EXPLAIN_TOKEN` | unset | Dedicated bearer token for read-only reports across **all** managed queues. |
| `SHUNT_TRACE_ATTEMPTS` | `0` | Retained attempts per queue (1–256 with the reader token). Zero disables history. |
| `SHUNT_TRACE_TITLES` | `legacy` | Set to `compact` with history enabled for shorter staging subjects. |
| `SHUNT_TOPIC` | — | Manage every repo with this topic (multi-repo mode) |
| `SHUNT_REPO` | — | `owner/repo` for single-repo mode (use this *or* `SHUNT_TOPIC`) |
| `SHUNT_BASE` | `main` | Protected base branch (single-repo mode) |
| `SHUNT_BOT_USER` | `mq-bot` | Bot username (for git auth + staging-branch push allow-list) |
| `SHUNT_BOT_EMAIL` | `<bot>@noreply.invalid` | Author email for staging commits |
| `SHUNT_STATUS_CONTEXT` | `merge-queue` | Required commit-status context. Use a literal name without glob syntax here and in `.shunt.yml` (`status_context`). |
| `SHUNT_MERGE_STYLE` | `merge` | Fallback method (`merge`, `squash`, or `rebase`) used only if shunt must restore a consumed auto-merge schedule. Normal landing keeps the method selected on the PR. |
| `SHUNT_MAX_BATCH` | `0` | Cap the initial rollup size (0 = unlimited) |
| `SHUNT_BATCH_LINGER` | `0` | Optional duration to wait before forming the first batch, allowing more ready PRs to accumulate (0 = disabled) |
| `SHUNT_BATCH_TARGET` | `0` | Start a lingering batch early once this many ready PRs are present (0 = wait the full linger window). |
| `SHUNT_BISECT_FANOUT` | `1` | Maximum concurrent bisection staging runs per queue. `1` preserves serial bisection. |
| `SHUNT_HOLD_DB` | — | Dedicated bbolt file for optional [hold, quarantine and cancellation controls](docs/holds.md). Single-writer deployments only. |
| `SHUNT_HOLD_POSTGRES` | `false` | Share holds through the checkpoint database. Enable on every replica with `SHUNT_POSTGRES_DSN`. See [migration instructions](docs/holds.md). |
| `SHUNT_REQUIRE_IF_HOLD` | `false` | Require the observed hold identity on manual unhold commands. |
| `SHUNT_HOLD_EVENTS_DURABLE` | `false` | Persist signed operator events until acknowledged. Requires a configured [event receiver](docs/holds.md). |
| `SHUNT_REJECT_BOUNCED_HEADS` | `false` | Ignore reschedules while the latest queue status on the exact commit is a Shunt rejection. A new commit is evaluated normally. Failed rejection writes are retried only for an unshared head on this base with no intervening status. Configure durable checkpoints to preserve pending writes across restarts. |
| `SHUNT_EXTERNAL_MERGER` | `false` | Leave schedule creation and cancellation to the external merger. Shunt still sets queue statuses and ignores rejected heads until the commit changes. |
| `SHUNT_REQUIRE_SCHEDULE_HEAD` | `false` | Require the last Forgejo pull_push event to precede scheduling and end at the current head. Missing or unreadable commit evidence blocks admission. Reschedule after a push. |
| `SHUNT_REQUEUE_CANCELLED` | `false` | Requeue cancelled staging checks without splitting or rejecting PRs. Automatic with holds or stale workflow cancellation. Otherwise the default retains legacy gate handling. Does not request any workflow cancellations. |
| `SHUNT_CANCEL_STALE_WORKFLOWS` | — | Comma-separated IDs of dedicated staging workflows. On retirement of unfinished attempts, try to cancel original bot push runs matching the exact branch and SHA. Background requests are limited to the queue fanout with up to 64 more pending per queue. Requires run/job read and cancellation permissions. Leave empty to disable. |
| `SHUNT_STRICT_PAGINATION` | `false` | Read paginated collections through an empty page when servers cap page size. Reject missing or duplicate open PR numbers and review IDs. Requires servers that honor page numbers and can add one read per list. |
| `SHUNT_VERIFY_MERGE_TREES` | `false` | [Verify merge trees](#merge-tree-verification) with Git. Hold the queue on missing evidence or a real mismatch. |
| `SHUNT_QUEUE_COMMENTS` | `false` | When true, maintain one sticky queue-status comment on each queued PR. Disabled by default to avoid extra write traffic. |
| `SHUNT_QUEUED_LABELS` | — | Comma-separated label names for queued PRs. |
| `SHUNT_TESTING_LABELS` | — | Comma-separated label names for PRs under test. |
| `SHUNT_MERGED_LABELS` | — | Comma-separated label names for merged PRs. |
| `SHUNT_MAX_CONCURRENT_RECONCILES` | `1` | Maximum number of managed repos reconciled concurrently within a single poll tick. `1` (the default) preserves serial per-repo behaviour exactly and is safe for all deployments. Values greater than `1` improve throughput when many repos are managed and their reconciles are I/O-bound, but increase peak forge API usage proportionally. |
| `SHUNT_STATE_PATH` | — | Recommended path to a local bbolt database for durable queue checkpoints. Leave empty for in-memory state. |
| `SHUNT_POSTGRES_DSN` | — | Supported Postgres DSN for durable queue checkpoints and replica coordination. Do not set it with `SHUNT_STATE_PATH`. Shunt applies migrations at startup. |
| `SHUNT_QUEUE_LEASE_TTL` | `45s` | Postgres queue-ownership lease duration (at least `1µs`). Long reconciliations renew every third of the lease and stop if renewal fails. Idle workers retry once and stop renewing after three lease periods without another poll to allow takeover. |
| `SHUNT_POLL_INTERVAL` | `10s` | Target cadence. Account for topic discovery, a config read per repository and pagination when sizing the API budget. |
| `SHUNT_UNSCHEDULED_TTL` | `0` | Optional reuse of negative schedule lookups for up to `1m`. A head or update timestamp change or a relevant webhook invalidates the result. Without these signals a new schedule may wait up to this duration plus polling time. Run-now selections and release checks stay fresh. |
| `SHUNT_STAGING_TIMEOUT` | `15m` | Positive Git staging deadline. Increase it for large repositories or slow transfers. |
| `SHUNT_REQUIRED_WORKFLOWS` | — | Comma-separated workflow IDs required on every staging push. |
| `SHUNT_REQUIRED_JOBS` | — | Comma-separated `workflow:job` pairs. Each job also requires its workflow. |
| `SHUNT_GATE_TIMEOUT` | `0` | Optional deadline per staging attempt (for example `2h`). A nonterminal result at the deadline uses the missing-gate retry policy. Zero leaves running jobs unbounded. |
| `SHUNT_PUBLIC_URL` | = `SHUNT_INSTANCE` | Base URL for the links written into PR comments (set when the bot reaches the forge over an internal URL) |
| `SHUNT_LISTEN` | `:8080` | Address for the `/healthz`, `/metrics`, `/status`, and `/webhook` endpoints |
| `SHUNT_WEBHOOK_URL` | — | Public URL Forgejo/Gitea should call, usually `https://shunt.example.com/webhook`. When set, shunt creates/updates a repository webhook for each managed repo. |
| `SHUNT_WEBHOOK_SECRET` | — | Optional shared secret for Forgejo/Gitea HMAC-SHA256 webhook signature validation |
| `SHUNT_FORGE_RATE_PER_SECOND` | `2` | Process-wide Forge API request rate |
| `SHUNT_FORGE_RATE_BURST` | `4` | Process-wide Forge API request burst |
| `SHUNT_FORGE_RETRY_INITIAL` | `250ms` | Initial backoff for safe Forge API reads |
| `SHUNT_FORGE_RETRY_MAX` | `2s` | Maximum backoff for safe Forge API reads |
| `SHUNT_FORGE_RETRY_ATTEMPTS` | `3` | Retries after the initial attempt for safe Forge API reads |
| `SHUNT_FORGE_OUTAGE_INITIAL` | `15s` | Initial quiet period after an unavailable Forge API |
| `SHUNT_FORGE_OUTAGE_MAX` | `5m` | Maximum Forge API outage quiet period |

For example, to require two workflows and two jobs in the first one:

```sh
SHUNT_REQUIRED_WORKFLOWS=ci.yml,lint.yml
SHUNT_REQUIRED_JOBS="ci.yml:build,ci.yml:unit tests"
```

Use exact workflow filenames and job display names from Forgejo. These
daemon-wide settings apply to every managed queue. Leave both empty for
the existing run and task behavior. With either set, Shunt requires the
Actions runs API with run counts and push events on the exact staging
branch and SHA. A task-only server cannot establish this evidence.
Job checks also require the full job array for a run, as in Forgejo 17.
Shunt fetches jobs only after the run checks pass. Each required name must
identify exactly one job in the latest attempt. Duplicate names are ambiguous.
Missing, ambiguous or skipped checks follow the missing-gate retry policy.
Multi-PR roots and bisection nodes stop after three retries if a gate
result is missing. Unreadable results at the deadline and requeued
cancellations share this budget for the same inputs. Checkpoints preserve
the retry count and exhausted phase. With operator storage,
inspect the `system:gate` batch hold and unhold it after repairing CI.
The hold covers the recorded heads only. Without operator storage, the
`gate_exhausted` phase waits for a rerun on the same staging ref.
Unrelated work can proceed while that group waits. A new
head or schedule withdrawal invalidates the old attempt. Missing results
on a single PR still follow the existing rejection policy.
A failed, cancelled or errored required job keeps its outcome even when its
workflow reports success. API errors stop that poll. A read failure at the
deadline can requeue work without rejecting the PRs. With operator controls
or stale-run cancellation enabled, Shunt first checks that the previous
run is no longer active. An unavailable run lookup delays the retry.
Changing requirements invalidates cached staging work on restart.

A runs or tasks count equal to the first page size may describe that page
alone. Shunt checks through an empty page even for one filtered result.
This costs one extra read for a single page. A larger total must remain
consistent across pages. Conflicting headers, repeated pages and incomplete
listings block release. Strict pagination also rejects rows beyond the
reported total. Cancellation checks also read through an empty page when
the count is missing so they can detect a retry on a later page. Servers
must honor page numbers.
Shunt cannot order matching staging runs or tasks without their run numbers.
It waits for clear evidence before accepting a pass. On task-only servers,
the check for running siblings can see only tasks the server has listed.
Required workflows still need the runs API.

The three PR label lists are optional and independent. For example,
`SHUNT_MERGED_LABELS="merged,ready for release"` configures two names.
Shunt trims surrounding whitespace, skips empty entries and keeps the
first occurrence of each exact name per list. Lists can share names.

Create the labels in each repository and allow the bot to edit issue
labels. Shunt uses the repository's label names, never a fixed ID.

```sh
SHUNT_QUEUED_LABELS=queue/waiting
SHUNT_TESTING_LABELS=queue/testing
SHUNT_MERGED_LABELS=queue/merged,ready-for-release
```

Eligible PRs waiting for a batch use the queued list. A staged PR keeps
the testing list while the gate runs and until its outcome is resolved.
A split or retry can return it to queued. Only a forge-confirmed merge of
the tested head released by Shunt qualifies for the merged list.

Shunt manages only the configured names. It removes obsolete associations
from the PR, keeps shared labels and skips additions that would displace
an exclusive label. It never creates or deletes repository labels.
Updates run in the background. Shunt processes testing labels in release
order and cancels obsolete work when a PR reaches the front for merge.
With spare API capacity it can update up to four PRs concurrently. When
capacity runs low it starts testing updates one at a time.

Under sustained contention, the first background read gets a turn after
four queue requests. Subsequent turns normally follow ten queue requests.
After the first merge in a batch, waiting and testing updates get a turn
every two requests. When merged labels are pending, up to 100 schedule
requests for the next batch can take priority between background turns.
Discovery can reuse the admission list from the same pass. Each write
still checks the live PR. Label additions share normal priority.
All requests count against the same rate limit. A short-lived state can
still expire before a write completes. Shunt reuses the label catalog for
up to 30 seconds, even when a configured name is missing. A failed addition
invalidates the catalog. Full scans of waiting PRs normally run at most
once every 30 seconds. If a batch fills, Shunt also checks new or changed
heads beyond the batch using the open PR list from admission.

The next reconcile retries failed scans and tracked updates. For PRs
found only by discovery, Shunt checks eligibility again on the next scan
before retrying a waiting label. Changes to tracked PRs take precedence
over older scan results. Leave all three lists empty to disable this work.

With only merged labels enabled, a durable checkpoint can resume a released
PR after restart and confirm its merge. Shunt does not backfill closed PRs
or infer a merge from a green check. A durable checkpoint retains the
confirmed PR number and tested head until label delivery succeeds. A
restart may repeat a read, but labels already present are not added again.

While a PR is tracked, a later scan can restore a missing managed label.
Shunt checks the current head again before applying a head-specific change.
A write already accepted by the forge can still complete after cancellation.
If updates keep failing, check the `label_update_failed` and
`label_scan_failed` events, repository label names, exclusive scopes and
issue write permissions. Fix persistent errors at the source. Repeated
retries alone cannot resolve a missing label or a permission denial.

If `SHUNT_WEBHOOK_URL` is set, shunt uses the same admin token it already needs
for branch protection to create or update a repository webhook for each managed
repo. It leaves unrelated hooks alone and only manages a hook whose URL matches
`SHUNT_WEBHOOK_URL` and whose type is Forgejo/Gitea's JSON webhook type.
Without that setting, configure a repository or
organization webhook yourself. shunt wakes immediately for auto-merge,
pull-request, review, status, and push events, but still polls on
`SHUNT_POLL_INTERVAL` so missed webhooks only add latency.

The Forge client shares its rate limit across the process. It retries only
`GET` and `HEAD` requests after transport failures or 5xx responses; writes are
never retried automatically. After retries are exhausted, the client quiets
normal requests until its outage backoff expires, then sends one health probe to
`/api/healthz` (falling back to authenticated `/api/v1/version` only when the
health endpoint returns 404). A failed probe defers the original request.
After a repository-specific 5xx, a request
outside that repository may trigger an early health probe. Operator token
lookups use background capacity. Stale workflow cleanup has a 30-second
budget and can defer cancellation when evidence is unavailable.
A 429 response starts a separate cooldown, which
a successful health probe does not clear; its `Retry-After` value is honored
when present.

Topic discovery ensures bot-only protection for `mq/<base>/staging*` when
registering a queue or replacing its configuration. It skips this step on
unchanged refreshes. If setup fails, the existing queue for the same base
keeps running. Reserve this prefix for shunt. Cleanup retains protected or
moved branches and skips deletion when it cannot verify the rule or tip.

Repos can override safe queue tunables with `.shunt.yml` in the repo root. In
multi-repo mode, shunt reads it from the discovered default branch before
choosing the managed base; in single-repo mode, it reads from `SHUNT_BASE`.
Missing files keep the global defaults. Invalid files are logged/rejected without
applying partial settings.

Set `SHUNT_STATE_PATH` to use the recommended local bbolt store. Set
`SHUNT_POSTGRES_DSN` to use the supported shared store. Leave both empty to use
in-memory state. Do not set both values. Durable stores save pending candidates,
active batch metadata, linger state, and bisection state. On restart, Shunt
checks active evidence before it resumes a staging attempt. Shunt derives fresh
work when the evidence is not valid. In Kubernetes, mount the bbolt path on a
persistent volume. An `emptyDir` path survives only container restarts in one
pod. Keep Postgres DSNs in a
runtime secret store. Only Postgres coordinates queue ownership across replicas:
each `(owner, repo, base)` has one lease holder, and a new holder reloads its
checkpoint before acting. bbolt and in-memory state are single-process options;
they do not provide cross-replica coordination.

After a stateless restart, check the native merge for any `unverified_release`.
If the PR is still open, cancel pending auto-merge, push a new commit and
schedule the new head for normal checks. Rescheduling the same SHA cannot
clear the block.
A previously granted success can still land independently. Shunt cannot
attribute or revoke that grant without evidence. A multi-commit rebase can
also obscure the expected first parent. Shunt rechecks the remaining PRs
on the new base when it cannot verify ancestry.
Before downgrading, finish pending conflict decisions or restore a pre-upgrade
backup. Older readers cannot resume conflict leaves without a staging SHA.

```yaml
base: trunk
status_context: shunt
merge_style: squash # merge, squash, or rebase
max_batch: 4
batch_linger: 30s
batch_target: 3
bisect_fanout: 2
```

## Observability

`GET /healthz` is process liveness only; it does not report Forge availability.
`GET /metrics` on `SHUNT_LISTEN` exposes dependency-free Prometheus text metrics
for each managed `(owner, repo, base)` queue. `POST /webhook` accepts
Forgejo/Gitea events and wakes reconciliation promptly.

- `shunt_queue_depth` — PRs currently known in the in-memory queue, including
  active batches and queued bisection candidates.
- `shunt_active_batch` — `1` while a queue has a staging batch under gate test.
- `shunt_forge_unavailable` — `1` if forge unavailability blocked the last
  reconciliation, even when Shunt retries without counting a reconcile error.
- `shunt_gate_exhausted` — `1` while any batch is paused after exhausting gate retries.
- `shunt_tree_hold` — `1` while merge tree verification has paused the queue.
- `shunt_lease_lost` — `1` when this replica cannot confirm queue ownership,
  including standby. Ignore its queue and blocker values until this returns
  to zero. Alert separately if no replica reports ownership.
- `shunt_queue_oldest_age_seconds` — process-local age of the oldest PR currently
  known in the in-memory queue.
- `shunt_batches_started_total`, `shunt_pr_merges_total`,
  `shunt_bounces_total`, `shunt_staging_conflicts_total`, and
  `shunt_reconcile_errors_total`.
- `shunt_speculative_started_total`, `shunt_speculative_promoted_total`, and
  `shunt_speculative_superseded_total` for speculative bisection attempts.
- `shunt_gate_outcomes_total{outcome="success|failure|cancelled|error"}` for
  terminal gate results.
- `shunt_time_in_queue_seconds_bucket/_sum/_count{outcome="merged|bounced|dropped"}`
  histogram for process-local time from first queue observation until the PR
  leaves the queue.
- `shunt_linger_seconds` — histogram of batch-linger window duration from when
  the first ready PR appeared until the batch was formed.
- `shunt_gate_seconds{outcome}` — histogram of gate run duration from staging
  until a terminal outcome, labelled by outcome.
- `shunt_native_merge_seconds` — histogram of time from releasing a PR to the
  forge auto-merge worker until the merge was observed.
- `shunt_reconcile_seconds` — histogram of per-queue `Reconcile` call duration.

Logs are structured JSON on stdout. Filter by `event` instead of matching
`msg` text. Use `component`, `owner`, `repo`, and `base` to narrow the search.
A successful batch normally logs `staged`, `gate_success`, then
`merge_released` and `landed` for each PR. Only `landed` confirms a merge.

When the release time is known, `duration_ms` on `landed` measures the time
from release until Shunt observes the merge. A failed release logs
`merge_release_failed` with `operation=release`. If a scheduled merge exceeds `timeout_ms`,
Shunt logs `merge_timeout` at warning level before attempting recovery.
`merge_restored` means the PR is queued for a fresh test.
`merge_recovery_failed` identifies the failed `operation` (`block`,
`check_schedule`, `schedule`, `pending` or `revoke`). `merge_recovery_exhausted`
indicates that the retry limit was reached. Investigate
`merge_parent_mismatch` immediately. It reports the expected and observed
first parent of a merge that already happened. Embedded clients must
return `target_url` on both commit status read paths so Shunt can
recognize and revoke its release. Shunt recognizes the exact link generated
by an older version with the same configured trailing slash.

Filter by `pr` and `head_sha` to follow admission. `pr_queued` records entry
into the queue. `pr_blocked` includes the reason and phase (admission,
requeue, staging or release). For required CI, `check` names the blocking
check and `status` gives its state. A missing report uses the required
pattern and `missing`. An empty state is `unknown`. Debug logging adds
`required_check` for passing checks and `pr_skipped` for unscheduled PRs
during admission scans.

Follow a batch by `run_id` and its position in a split by `lineage_path`.
For a failed gate, `bisected` pairs `first` and `second` with their child
paths `first_path` and `second_path`. A `staging_conflict` identifies
`conflict_pr` and the resulting `prefix` and `suffix` when split.
For a retry without a split, `batch_requeued` lists the returning `prs`
and the `reason`.
Each staging attempt has its own `staging_branch` and reports `staging_sha`.
Use `pr` for individual decisions and `prs` for groups. For `webhook_received`,
`webhook_event` identifies the incoming event, such as `push`.

With durable state enabled, `checkpoint_restored` reports active and
pending batch counts, bisection trees and undelivered events after a
restart or ownership change. Compare `saved_active` and `saved_pending`
with `active_batches` and `pending_batches` to see what resumed. A native
release emits `merge_timeout` once even when recovery needs several polls.
`checkpoint_discarded` identifies stale or
legacy work. `checkpoint_failed` names the failed operation. Debug logs
also show missing, saved and deleted checkpoints.

Metrics are process-local and
restart when the process restarts; queue-age and time-in-queue observations
start when the current process first sees a PR, and persisted history remains
a roadmap item. Forge API rate limiting and health circuits are also
process-local, including when queue ownership is coordinated through Postgres.

`GET /status` exposes the process-local queue membership as JSON for lightweight
ops surfaces that need more detail than counters. `GET /status.html` serves the
same data as a small human-readable page.

The core JSON shape is stable: `active_batches` and `pending_batches` remain
`[][]int`. Use `activity` on the current owner, not the operator's `batches` list.
That list omits batches already released to the forge.

- `active` includes testing, waiting for native merge, unconfirmed cancellation,
  reservations under investigation and queued or lingering work.
- `held` means a queue hold, drain, outage or tree check blocks new work.
  Active batches take precedence. A hold on one PR does not stop the queue.
- `idle` means the last successful pass saw no work or queue blocker.
- `unknown` covers startup, reconciliation, errors, lease loss and observations
  older than one lease TTL from the start of a pass. Treat missing queues
  and missing fields as unknown. Between batches, wait for a fresh admission
  scan before treating the queue as idle. A shared head or a release whose
  owner cannot be verified can also leave activity unknown.

Only consider independent work on a fresh idle observation. This snapshot
does not reserve capacity. Use mutual exclusion if work must never overlap.

Additional fields include:

- `active_batch_states` — per-active-batch phase detail:
  `{prs, phase, phase_since}`. Phase is one of `waiting_gate`,
  `waiting_merge`, `bisecting`, or `gate_exhausted`.
- `linger_since` — RFC3339 timestamp present while the queue is in the
  batch-linger accumulation window; absent otherwise.
- `config` — safe resolved configuration: `{config_source, base, merge_style,
  max_batch, batch_linger, batch_target, bisect_fanout}`. `config_source` is
  `"repo"` when a `.shunt.yml` was found, `"default"` otherwise. Tokens,
  URLs, bot credentials, and lease identifiers are intentionally excluded.

Set `SHUNT_QUEUE_COMMENTS=true` to add a small PR-visible status surface. While a
batch waits for the optional linger window, shunt posts a queued acknowledgement;
otherwise it shows the active testing state directly. It keeps one sticky status
comment per queued PR, identified by a stable hidden marker, and edits that comment
only when the displayed queue state changes. The comment shows the repo, base branch,
queue position, current state (including requeues and retries), and active batch when
known. This is off by default because it adds issue-comment API reads/writes on
repositories that opt in.

Terminal outcomes are always reported on the source PR, even when sticky queue
comments are disabled. shunt maintains one separate durable outcome comment per PR
and updates it when the outcome changes, so a PR can have both a sticky status
comment and an outcome comment. Rejected PRs receive a failed or errored
source-head status, auto-merge is cancelled, and the outcome comment includes the
rejection reason and a staging run/commit link when one exists. PRs skipped before
landing because their head changed, auto-merge was cancelled, or the forge did not
complete its scheduled merge receive an error status and an explanatory outcome.

## Revision builds

`REVISION` records the next fork build without the leading `v`. For example,
`0.13.0-r1` uses the 0.13.0 upstream baseline. Increment the revision for
another release on that baseline. Start again at `r1` after updating the
baseline and the changelog. Use exact tags because SemVer treats the
revision suffix as a prerelease and sorts it lexically.

Fork CI checks the binary, image and chart on pull requests and pushes to
`develop`. Use `shunt --version` to inspect a binary without configuration
or a forge connection. A plain local build reports `dev`.

A release requires a separate tag push. Check the reviewed commit and CI
results first. The fork release workflow accepts only the tag matching
`v` followed by the contents of `REVISION`. The image and chart use the
same version without the leading `v`. When installing a fork revision,
replace the upstream registry paths and version below, including the
image name and tag in a Kustomize overlay.

## Deploy

Download a binary from the GitHub release, run the GHCR image, or deploy with
Helm/Kustomize. The container intentionally includes native `git` rather than a
pure-Go git library so staging merges match real Git behavior.

```sh
cp examples/.env.example .env
$EDITOR .env
docker run --stop-timeout 30 --rm --env-file .env ghcr.io/rbtr/shunt:0.13.0

helm install shunt oci://ghcr.io/rbtr/charts/shunt \
  --version 0.13.0 \
  --set config.instance=https://forge.example.com \
  --set token.existingSecret=shunt-bot

kubectl apply -k deploy/kustomize/base
```

- Kubernetes manifest: [`examples/kubernetes.yaml`](examples/kubernetes.yaml)
- Docker Compose: [`examples/docker-compose.yml`](examples/docker-compose.yml)

## Compatibility

Allow 30 seconds for container shutdown. Shunt gives the current pass up to
20 seconds to finish before cancellation.

Before upgrading Helm from R7, choose one mode explicitly. With both values
set, R7 used topic discovery. Clear `config.repo` to keep discovery or clear
`config.topic` to manage just one repository and configure its branch rule
manually. Server-side Helm upgrades check the installed Deployment for
this conflict. Offline renderers cannot check live state.

The [integration tests](docs/forge-integration-tests.md) exercise native
scheduled merges on **Forgejo 17.0.4** and **Gitea 1.25.4**. On each server,
one successful staging workflow releases three PRs in order with Git tree
verification enabled. Earlier Forgejo checks covered v15.x and Codeberg's
v16 deployment. Test other versions before relying on their Actions metadata.

Runs entirely outside the forge via its REST API — Forgejo and Gitea have no
in-process plugin system, so a sidecar bot like this is the idiomatic way to add
a merge queue.

## Security posture

Run shunt as a dedicated bot identity and give it access only to repositories it
is allowed to manage. Prefer per-repository bot tokens for single-repo
deployments, or tightly scoped bot/org tokens for the opted-in repositories when
your Forgejo/Gitea version supports that model.

Current Forgejo/Gitea APIs still require repository admin permission on every
managed repository because shunt reads and reconciles branch-protection rules,
and because managed webhooks are repository settings. The token should still be
scoped to the minimum managed repositories and operations. Token models vary, so
map the token to these permission categories rather than assuming a specific
scope name:

- read repository, pull request, timeline, commit-status, and workflow-run state.
  Verify `GET /repos/{owner}/{repo}/actions/runs` with the bot token before
  deployment. Gitea 1.25.4 requires repository ownership on this endpoint
  even for a repository administrator. In the disposable Forgejo 17.0.4
  fixture a separate repository administrator can list runs. Neither
  fixture uses a site administrator;
- discover opted-in repositories by topic in multi-repo mode;
- manage branch protection for opted-in repositories;
- create or update the shunt-managed repository webhook when
  `SHUNT_WEBHOOK_URL` is set;
- create commit statuses, write PR comments, and restore or cancel scheduled
  auto-merge during recovery and bounce handling;
- use Git to fetch PR heads and push only `mq/...` staging branches. Base branch
  changes are made by the forge's scheduled auto-merge worker after the queue
  status passes.

Keep tokens in your runtime secret store, never in the repository. The examples
use placeholders only; real tokens should be supplied through environment
variables, Docker secrets, Kubernetes Secrets, or an equivalent secret manager.

If `/webhook` is exposed beyond a trusted private network, set
`SHUNT_WEBHOOK_SECRET`; managed repository hooks use the same secret. Set
`SHUNT_PUBLIC_URL` when shunt reaches the forge over an internal URL so PR
comments use the public forge address. Both base URLs must omit credentials,
queries and fragments. Use the final API address in `SHUNT_INSTANCE`. Links
to external HTTP(S) CI services are preserved. Invalid run links fall back
to the staging commit.

Before changing staging protection, shunt checks the first rule matching
any part of its staging pattern. Resolve overlapping rules on the forge
if an earlier rule takes precedence. Git subprocesses receive the askpass
settings for that command without inheriting other `SHUNT_*` variables.

## Pull request dependencies

Enable `SHUNT_PR_DEPENDENCIES=true` (Helm `config.prDependencies`) to
recognize a standalone line such as `Depends-On: #12, #15` in a PR body.
Each prerequisite must merge into the same target branch in this repository
before its dependent can stage. Splits and release recheck dependencies.
Use `explain` to diagnose cycles, missing or closed PRs and malformed
declarations. A traversal stops at 32 levels or 128 distinct prerequisites.
An editable PR description expresses ordering only. It grants no permissions.
Disabled by default. Finish dependent work before rollback. No migration.

## Cancellation tracking

With operator storage enabled, [cancellation receipts](docs/holds.md#confirmation)
survive restarts and prevent replacement staging until termination is confirmed.

## Shared test capacity

Set `SHUNT_MAX_ACTIVE_TESTS` (Helm `config.maxActiveTests`) to a positive
number to cap staging attempts across queues using the same operator store.
Use durable checkpoints. Each branch counts once, even with multiple jobs.
A missing gate can reuse its slot only after a successful check for active runs.
After restart, reservations missing from the checkpoint block fresh staging
for that queue until the initial ten-minute indexing grace has elapsed and
a complete run listing shows no live work on the reserved branch. Unreadable
listings keep the reservation. Checks reuse reconciliation at most once per
30 seconds per unresolved branch. No extra worker or schema change is needed.
An optional `SHUNT_RETRY_BUDGET` (`config.retryBudget`) limits additional
reservations per identical ordered set of heads per hour. Both default to
zero (off). Retry history is partitioned by digest prefix and imported
with the operator store. Earlier inline records still count until expiry.
Before reverting to an inline-only build, drain and wait one retry window
(one hour) after the last reservation. Reservations include failed pushes. Queues waiting for slots
take turns in request order. Unused waiting tickets expire after two minutes.

Drain all queues before changing limits, removing queues, importing state or
rolling back. Use identical settings on all replicas. Capacity is stored in
the operator database. A removed queue with active reservations may need
its owner restarted to reconcile them. This controls Shunt staging requests,
not external jobs or processes still running after a lost forge response.

`shunt_cost_seconds` reports queue wait before staging, summed workflow runtime
when start and stop timestamps are available, elapsed time to observe a
cancellation outcome and elapsed time of retired attempts. Retired time
estimates wasted time and includes runner wait. It is not billed CPU time.

## Dry run

Use `shunt dry-run '{"owner":"org","repo":"app","base":"main"}'` or the
`dry_run` action with the same credentials, Helm settings and endpoint as
explain. The candidate list previews the next group in queue order. It is
null if missing evidence prevents a prediction. A lingering batch may grow.
The preview honors captured Run now heads and pending cancellation guards.
It does not consume a request or reserve test capacity.
Review required contexts, approval count, the configured staging policy
and each forge mergeability flag. False means the forge reports the head
cannot merge. Null means unknown. Combined conflicts and actual test
results remain unknown without staging. This operation neither writes
queue state nor grants permission to merge. No migration is required.

## Explain admission

Upgrading with older Helm values leaves history disabled and keeps legacy
titles. To opt in, set `explainSecret.existingSecret` and `config.traceAttempts`.

For [read-only access and queue history](docs/history.md), configure a
dedicated `SHUNT_EXPLAIN_TOKEN`. Run `shunt explain org app main` with the
reader token. This works independently of operator controls.

With operator controls enabled (Helm `holds.enabled`), run
`shunt explain '{"owner":"org","repo":"app","base":"main"}'` or POST
the same object with `"action":"explain"` to `/api/v1/holds` on the queue
owner. The normal operator ACL applies. Each open PR targeting that branch
has a SHA, eligibility, reason code and next action. Positions count eligible
heads, with existing batches first. The reason identifies the first blocker.
An unknown result means evidence was unavailable. This read-only view uses
the last published queue order and live forge checks. It grants no merge
permission and adds no persistent state or migration.

## Schedule actors

Set `SHUNT_SCHEDULE_ACTORS` (Helm `config.scheduleActors`) to a JSON string
such as `{"org/app@main":{"users":["alice"],"bots":["queue-bot"],"teams":[7]}}`.
Keys match the exact repository and target branch. Unlisted queues retain
their existing behavior. Users and bots are exact forge logins. Teams are
numeric forge team IDs. This policy does not grant merge or operator access.

The latest schedule must follow a visible push with the full current SHA.
Missing actor data, ambiguous timeline order, cancellation or a later push
blocks admission. Forges without this evidence cannot use this option.
The same checks apply with an external merger. Disable scheduling before
rolling back to a version that ignores this policy. No migration is required.

## Alternative staging gates

Set `SHUNT_GATE_ALTERNATIVES='full|quick:lint,quick:unit'` or Helm
`config.gateAlternatives` to accept a successful full workflow or a
successful quick workflow with both named jobs passing. Use workflow IDs.
A comma means AND and a pipe means OR. List alternatives explicitly.
Workflows outside the alternatives retain normal aggregation. Required
workflows and jobs apply independently, even when also named in an alternative.
Only the latest matching staging push and its current job attempt count.
Without a run attempt field, Shunt uses the highest reported job attempt.
Remove this setting before rolling back. A policy change invalidates cached
gate evidence. The default is empty.

## Infrastructure failures

With operator storage enabled, set `SHUNT_INFRA_WORKFLOW` to a dedicated
infrastructure check. This makes the workflow required. Only the latest
matching staging push with an explicit `error` counts. A test `failure`
still takes the normal isolation path. Do not use a general test workflow.

After `SHUNT_INFRA_THRESHOLD` distinct staging attempts (default 3), the
queue pauses new staging for `SHUNT_INFRA_COOLDOWN` (default 10m). One
retry can probe recovery per interval. Success clears the incident.
Helm uses `config.infraWorkflow`, `infraThreshold` and `infraCooldown`.

Read `outage.id` from operator status and use `shunt reset-budget` with
queue scope, a new ID, a reason and that ID as `if_hold`. The HTTP action
is `reset_budget`. Reset before disabling the policy or rolling back.
The existing operator store persists incidents without a schema change.

## Drain a queue

Use [drain and resume](docs/holds.md#drain-and-resume) to finish pending and
active work while keeping new arrivals out of the queue.

## Start a waiting batch

With [operator controls](docs/holds.md#run-now) enabled, use `shunt holds` to read
the current window and `shunt run-now` to end its wait once. Existing tests,
holds, admission rules and batch limits still apply.
By default a failed manual batch is held for review. To keep automatic
splitting for these batches, set `SHUNT_RUN_NOW_FAILURE=bisect` (Helm
`holds.runNowFailure`). Automatic batches retain their usual behavior.

## Merge tree verification

Staging clones only the target branch and fetches the selected PR refs.
A staging operation has a 15-minute limit. Each Git tree lookup has a
two-minute limit. Git HTTP transfers below one byte per second for
60 seconds time out. Retained staging refs still consume server storage.

Set `SHUNT_VERIFY_MERGE_TREES=true` to compare each native merge with its
tested prefix. Before release Shunt fetches the staging history and base
commit by ID, checks the staged heads and reads tree IDs directly from Git.
During native merge polling, Shunt reads the first parent and tree from
the same Git object. It compares trees only when the first parent matches
the expected base. A different parent invalidates the tested prefix, so the
remaining PRs return to the queue. This can happen with a multi-commit
rebase. Git fetch access by object ID is required because the forge API
can return a commit ID in the tree field.

A failed lookup or conflicting first-parent evidence (`merge_tree_unavailable`)
or a different native tree
(`merge_tree_mismatch`) holds the queue without splitting or retesting.
Inspect `tree_hold` in `/status` or `/status.html`. A mismatch includes the PR
and both trees. A later lookup failure cannot undo an existing merge.

This safety stop lasts for the engine's lifetime. Repair Git access or
investigate the changed merge before restarting. With checkpoints enabled,
Shunt saves the tested prefix before setting success on each PR. A failed
save blocks release. After a crash or lost response Shunt checks the status
target and timestamp against the staging attempt before trusting delivery.
If delivery is uncertain, Shunt waits up to five minutes for evidence
before retrying an open PR. A merged head without verifiable delivery
holds the queue. Operator commands and test slot cleanup remain active
during this hold. Shunt checks the native tree before discarding a stale
remainder. It stops again if verification still fails. Without checkpoints a restart loses the in-memory batch.

With tree verification off, Shunt can recover an interrupted release from
the saved staging batch and its commit status. After a lost response,
Shunt checks the status target and time before treating a base change as
unrelated to the release. If a timeout reveals a
shared head or another staging decision, Shunt leaves that status untouched
and rechecks the remaining PRs on a fresh base. Look for `release_superseded` when investigating the skipped head.
While another staging success remains on that head, Shunt skips it at
admission. This hint is in memory, so restarting can cause one extra test.
Closing an unmerged PR, changing its target branch or withdrawing its
schedule revokes Shunt's own success on an unshared head. A failed write
keeps the release pending.

Commit statuses apply across branches. The built-in forge client checks
all open PRs in the repository for shared heads. It skips a shared commit
until only one open PR uses it. The final batch check can also verify
ownership for the first release. Each subsequent release needs a fresh
scan, which can require extra pages on large repositories. During testing,
Shunt can request the oldest PRs first if they make up the running batch.
If the server rejects that order, Shunt uses ordinary pages until the
next admission check. A refresh can stop once it finds all its PRs unless
strict pagination is enabled. This shortcut never establishes exclusive
ownership of a commit.
For frequent polls, Shunt checks the PR heads, targets and open state
each time, but spaces full eligibility checks for a running batch at least
five seconds apart. A cancellation or review change can take until the
next full check to appear. Shunt completes any deferred check before
acting on a gate result. Release checks and their freshness are unchanged.

When a 100-entry page fills and more PRs may exist, Shunt uses the
reported total, up to 500, to size the next ownership scan. With no total
it tries 500. If the list grows beyond that initial estimate, Shunt can
raise the limit to 500. A first-page HTTP 400 or 422 triggers a retry
at a smaller size.
Every scan starts on page one and checks the current list, including new
PRs beyond the previous total. Only the page size is remembered.
With tree verification enabled, Shunt reads the native commit from Git
while checking whether another PR inherited the approval. If the commit
is not yet visible, Shunt retries at the usual verification point. The
next PR waits for both checks and gets its own fresh ownership scan.

## Upgrading with checkpoints

Stop all replicas and back up the checkpoint and hold stores together before
starting the new version. Keep the previous binary and configuration. Avoid
mixed versions. An older writer can drop newer fields in bbolt or leave a
stale PostgreSQL snapshot. Shunt stops processing the affected queue if the
snapshot conflicts with its queue columns.

To roll back, stop all replicas and restore the pre-upgrade backup into
separate storage. Keep the upgraded state for comparison. Reconcile merges,
PR heads, running jobs and hold changes since the backup before resuming
with the previous version. Restoring a database cannot undo forge operations.

## Status & roadmap

Shunt polls as a backstop for missed webhooks. Durable checkpoints are
optional. Use PostgreSQL for multiple replicas. See the
[roadmap](ROADMAP.md#current-limitations) for deployment limits and
[validation coverage](ROADMAP.md#validation).

## License

[MIT](LICENSE).
