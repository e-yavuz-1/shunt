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

There are **no bot commands**: a PR joins the queue when you enable Forgejo's
built-in *"Merge when checks succeed"*.

---

## Why

Per-PR required checks don't keep `main` green — two PRs that each pass alone can
break together once both land. The usual fix, a merge queue, tests each PR
against the state it will actually merge into. GitHub's does this by
speculatively testing stacks **in parallel**, which burns CI minutes. shunt
instead tests the **entire batch at once** and only pays for bisection when
something is actually broken:

- **Green path:** N PRs, **1** CI run.
- **Red path:** ~`log₂(N)` extra runs to isolate the culprit(s).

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
     bisection fan-out. Innocent PRs are **never** bounced.

Branch protection requires the `merge-queue` status on the base branch. shunt
removes its bot from the base branch's direct-push allow-list and grants it
direct-push access only to shunt-owned staging branches. Full detail and the
validated Forgejo mechanics are in
[`docs/design.md`](docs/design.md).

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
| `SHUNT_INSTANCE` | — (required) | Forge base URL, e.g. `https://forge.example.com` |
| `SHUNT_LOG_LEVEL` | `info` | Minimum JSON log level (`debug`, `info`, `warn`, `error`). Invalid values stop startup. |
| `SHUNT_EXPLAIN_TOKEN` | — | Enable read-only reports for all managed queues with a dedicated bearer token. |
| `SHUNT_TRACE_ATTEMPTS` | `0` | Retain [queue history](docs/history.md) per queue (1–256). Requires the Explain token. |
| `SHUNT_TRACE_TITLES` | `legacy` | Use `compact` with history enabled for short staging subjects. |
| `SHUNT_TOKEN` | — (required) | Bot API token; see [Security posture](#security-posture) |
| `SHUNT_TOPIC` | — | Manage every repo with this topic (multi-repo mode) |
| `SHUNT_REPO` | — | `owner/repo` for single-repo mode (use this *or* `SHUNT_TOPIC`) |
| `SHUNT_BASE` | `main` | Protected base branch (single-repo mode) |
| `SHUNT_BOT_USER` | `mq-bot` | Bot username (for git auth + staging-branch push allow-list) |
| `SHUNT_BOT_EMAIL` | `<bot>@noreply.invalid` | Author email for staging commits |
| `SHUNT_STATUS_CONTEXT` | `merge-queue` | Required commit-status context |
| `SHUNT_MERGE_STYLE` | `merge` | Fallback method (`merge`, `squash`, or `rebase`) used only if shunt must restore a consumed auto-merge schedule. Normal landing keeps the method selected on the PR. |
| `SHUNT_REQUIRED_WORKFLOWS` | — | Workflow IDs required on each staging push, separated by commas |
| `SHUNT_REQUIRED_JOBS` | — | Comma-separated `workflow:job` pairs. Each job also requires its workflow. |
| `SHUNT_GATE_ALTERNATIVES` | — | Additional check groups. At least one group must pass. |
| `SHUNT_MAX_BATCH` | `0` | Cap the initial rollup size (0 = unlimited) |
| `SHUNT_BATCH_LINGER` | `0` | Optional duration to wait before forming the first batch, allowing more ready PRs to accumulate (0 = disabled) |
| `SHUNT_BATCH_TARGET` | `0` | Start a lingering batch early once this many ready PRs are present (0 = wait the full linger window). |
| `SHUNT_BISECT_FANOUT` | `1` | Maximum concurrent bisection staging runs per queue. `1` preserves serial bisection. |
| `SHUNT_GATE_TIMEOUT` | `0` | Retry a nonterminal staging gate after this duration. Zero disables retries. |
| `SHUNT_REJECT_BOUNCED_HEADS` | `false` | Skip a rescheduled head while its latest queue status records a shunt rejection. A new commit is evaluated normally. |
| `SHUNT_QUEUE_COMMENTS` | `false` | When true, maintain one sticky queue-status comment on each queued PR. Disabled by default to avoid extra write traffic. |
| `SHUNT_MAX_CONCURRENT_RECONCILES` | `1` | Maximum number of managed repos reconciled concurrently within a single poll tick. `1` (the default) preserves serial per-repo behaviour exactly and is safe for all deployments. Values greater than `1` improve throughput when many repos are managed and their reconciles are I/O-bound, but increase peak forge API usage proportionally. |
| `SHUNT_STATE_PATH` | — | Optional path to a local bbolt database for durable queue checkpoints. Leave empty for in-memory state. |
| `SHUNT_POSTGRES_DSN` | — | Optional Postgres DSN for durable queue checkpoints and replica coordination. Mutually exclusive with `SHUNT_STATE_PATH`; migrations are applied at startup. |
| `SHUNT_QUEUE_LEASE_TTL` | `45s` | Postgres queue-ownership lease duration (at least `1µs`); renewed once per reconciliation tick, whose work is bounded to half this duration. |
| `SHUNT_POLL_INTERVAL` | `10s` | Reconcile cadence |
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

By default shunt checks the latest staging run of each workflow, including
on task-only servers. A staging push requires `event` or `trigger_event`
to report `push`. If both are present they must agree. Other events are
ignored. Missing or conflicting evidence on the staging SHA and branch
blocks release, even with an earlier successful push. Check the server's
Actions API before upgrading. Servers omitting both fields need an upgrade.
Each matching workflow needs an identifier and a positive run number.
Conflicting staging indices or overlapping task pages prevent release.
On task-only servers, identical rows without IDs on separate pages cannot
be distinguished from repeated results. Shunt waits for clear evidence.
At least one check must succeed. Skipped checks alone
cannot pass the gate, and an empty task status keeps the gate waiting.
When independent workflows report multiple terminal problems, shunt
selects `error` before `cancelled` before `failure`, regardless of order.

Shunt checks for schedule withdrawals through the first empty timeline
page. A short page can still precede a withdrawal. A missing or repeated
page stops that schedule lookup.

When the server reports a positive
`total_count`, shunt reads all pages of runs or tasks even if a page is short.
A missing page or changing count stops that poll. Older servers without a
count must honor the requested page size.

To require specific checks on **every**
managed queue, use the exact workflow IDs and job display names from the forge.
For example, require lint and the build job, plus either the full suite or
both quick jobs:

```sh
SHUNT_REQUIRED_WORKFLOWS=lint.yml
SHUNT_REQUIRED_JOBS=ci.yml:build
SHUNT_GATE_ALTERNATIVES='full.yml|quick.yml:unit,quick.yml:integration'
```

Commas mean AND within a group and `|` separates alternatives. Independent
workflows still gate the batch. An alternative cannot waive a required check.
Missing, skipped or ambiguous required checks keep the batch waiting. These
options require the Actions runs API with a stable `total_count`, push event,
branch and commit SHA. Named jobs also need the full jobs array for the run.
Task-only servers cannot verify these rules. Leave all three settings empty
to use the default gate and allow the legacy task fallback.

For Helm use `config.requiredWorkflows`, `config.requiredJobs` and
`config.gateAlternatives`. Restart shunt after changing the settings.
No storage migration is needed.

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
health endpoint returns 404). A 429 response starts a separate cooldown, which
a successful health probe does not clear; its `Retry-After` value is honored
when present.

shunt also creates bot-only protection for its staging ref pattern
`mq/<base>/staging*`. Staging refs are immutable per attempt and retained for
audit/debug links; do not point unrelated workflows or branches at that prefix.

Repos can override safe queue tunables with `.shunt.yml` in the repo root. In
multi-repo mode, shunt reads it from the discovered default branch before
choosing the managed base; in single-repo mode, it reads from `SHUNT_BASE`.
Missing files keep the global defaults. Invalid files are logged/rejected without
applying partial settings.

Set `SHUNT_STATE_PATH` to persist queue checkpoints in a local bbolt database, or
set `SHUNT_POSTGRES_DSN` to use Postgres. Leave both empty for in-memory state;
do not set both. Durable stores preserve pending candidates, active batch
metadata, linger state, and bisection counters across restarts. Active batches
are re-staged after restore rather than landed from pre-restart CI results. In
Kubernetes, mount a bbolt path on a persistent volume; an `emptyDir` path only
survives container restarts within the same pod lifetime. Keep Postgres DSNs in a
runtime secret store. Only Postgres coordinates queue ownership across replicas:
each `(owner, repo, base)` has one lease holder, and a new holder reloads its
checkpoint before acting. bbolt and in-memory state are single-process options;
they do not provide cross-replica coordination.

```yaml
base: trunk
status_context: shunt
merge_style: squash # merge, squash, or rebase
max_batch: 4
batch_linger: 30s
batch_target: 3
bisect_fanout: 2
```

### Queue recovery

Shunt checks the current target branch, head and admission rules again before
staging a retry. The built-in stager verifies each fetched pull ref against
the admitted SHA. Custom stagers should check `MergedRef.HeadSHA` too.
A missing or moved ref keeps the group queued. Only an actual merge conflict
can split a group during staging. If a PR merges outside the current release,
shunt tests the remainder against the updated base before releasing it.
The built-in client rechecks the gate and live base before each release.
After a native merge, the new tip must be the confirmed merge commit and
its first parent must be the previous tested tip. Missing merge evidence
or a multi-commit rebase causes a fresh test of the remaining PRs.
Custom forge adapters without branch lookup retain their existing checks.

With PostgreSQL leases, Shunt locks and verifies the acquired lease term
before updating or removing a checkpoint. A standby cannot replace the
current owner's state. Keep holder IDs distinct across processes.

The built-in client checks the staging branch name and SHA before cleanup.
On restart, interrupted branches from the active checkpoint are retired.
Existing queue ticks process at most one deferred cleanup each, with a
two-second timeout and up to three retries after 30, 60 and 120 seconds.
With checkpoints enabled, up to 256 pending cleanups, their retry counts
and deadlines survive restart. PostgreSQL migration 007 adds the
`retired_stages` column. Let pending retries finish before rolling back.
Without checkpoints retries remain in memory. Review branches manually
if the backlog fills or retries are exhausted.

To require a new commit after rejection,
set `SHUNT_REJECT_BOUNCED_HEADS=true` (Helm `config.rejectBouncedHeads`).
This uses the queue status context on the commit, shared by PRs with that SHA.

If a gate can stall, set `SHUNT_GATE_TIMEOUT` (Helm `config.gateTimeout`)
above the longest expected CI run, for example `2h`. The first eligible
group gets up to three fresh staging attempts after the initial one. A
timeout never counts as a failed test. Shunt keeps checking the final
attempt for a late result. A timeout retry requires confirmation that
the previous staging branch has no active runs, even without a global
capacity limit. An empty or incomplete run list does not confirm this.
Retries never cancel existing CI runs. With timeouts enabled, restart waits
for checkpointed attempts to stop before staging again. This requires a
runs endpoint with branch filtering. Restart resets the gate retry budget.
Shunt checks initial and replacement branches after a lost push response
before retrying, even when gate timeouts are disabled. Checkpoints record
the branch before push so this also survives a restart. Drain pending
pushes before rollback because older readers require an acknowledged SHA.
Without operator storage an inconclusive run list needs forge-side recovery.

With checkpoints enabled, restart restores queue order and native merge
timeout counts per head. Active work is tested again. Existing snapshots
start with no timeouts. The PostgreSQL startup migration adds a
`merge_strikes` column. Older versions ignore the column and do not maintain
counts. Drain queues before rolling back to avoid stale counts.

## Optional queue labels

Use existing repository labels. Each list is optional. Spaces around names,
duplicates and empty entries are ignored. Helm keys are `config.queuedLabels`,
`config.testingLabels` and `config.mergedLabels`.

```sh
SHUNT_QUEUED_LABELS=queue/waiting
SHUNT_TESTING_LABELS=queue/testing
SHUNT_MERGED_LABELS=queue/merged,ready-for-release
```

Grant the bot permission to edit PR labels. Shunt only changes associations
for configured names and leaves occupied exclusive scopes alone. Updates
run in the background under the shared API limit. Short transitions can be
superseded before delivery. Leave all three empty to disable label work.

Merged labels require a confirmed merge of the released head. With durable
checkpoints, even merged-only configurations recover recorded releases and
unfinished writes after restart. If the same head is still open, recovery
keeps its receipt for up to five minutes from restart. Existing reconcile
ticks recheck outstanding open releases at 30-second intervals when no
admission result is available. A crash before the release is saved cannot
be reconstructed from a green gate. There is no historical backfill.
PostgreSQL adds a `merge_labels` column at startup. Drain pending updates
before rollback. Disabling labels leaves existing associations in place.

## Observability

Filter JSON logs by `owner`, `repo`, `base` and `event`. Follow a pull request
by `pr` and `head_sha`, or a staging attempt by `staging_branch` and
`staging_sha`. The normal sequence is `staged`, `gate_success`,
`merge_released` and `landed`. Only the last event confirms the merge.
Gate and native merge durations are in milliseconds. Look for
`pr_blocked` (including `check` and `status` for external CI),
`bisected`, `batch_requeued`, `merge_timeout` and `checkpoint_restored`.
Debug logging adds passing checks, unscheduled PRs and checkpoint writes.
Webhook events use `webhook_event` for the incoming event type.

### Find a previous staging attempt

With [history](docs/history.md) enabled, run `shunt history org app main pr=42`
to find the tested head, its ordered batch, observed runs and merge outcome.
Use `commit=<full-sha>` to trace a staging revision back to its PRs.
For a completed batch, `shunt history org app main attempt="$id" verify=tree`
compares the tested tree with the final observed merge on demand.

### Explain a queue

With [operator controls](docs/holds.md#operator-reports), use
`shunt explain '{"owner":"org","repo":"app","base":"main"}'` for a
repository-scoped report. This uses the same credentials as Dry-run.

Leave `SHUNT_EXPLAIN_TOKEN` unset to disable the separate `GET /explain`
endpoint. To enable it, use a separate
secret on the server and CLI. It grants read access to **all** queues on
that process. Keep the listener private and use TLS outside loopback.
For Helm set `explainSecret.existingSecret` and `explainSecret.key`.
Use `config.logLevel` to change log verbosity.

```sh
SHUNT_EXPLAIN_URL=https://queue.example.org shunt explain org app main
```

The CLI calls `GET /explain?owner=org&repo=app&base=main` with a bearer token
and prints JSON. The default URL is `http://127.0.0.1:8080`. Each open PR
targeting the branch has a SHA, eligibility, code and next action. Positions
count eligible heads in the last published batch order, then by PR number.
A valid Run now request gives its selected heads the first positions.
During infrastructure backoff, `retry_delay` shows the retry time for the
affected group. Dry-run excludes that group until the delay ends.
The `required` list includes branch checks and staging workflows. A colon
names a job, commas combine checks and `|` separates alternative groups.
`changed` indicates a new head on an active PR or a pending selection. `unknown` means evidence was
unavailable. The report checks schedules, statuses and reviews on demand
without scheduling, staging or granting merge permission. The forge can still
refuse admission. Use the queue owner in multi-replica deployments. A missing
report returns 404 and concurrent requests return 429. Reports share the
forge rate limit and time out after two minutes. No storage changes are needed.

`GET /healthz` is process liveness only; it does not report Forge availability.
`GET /metrics` on `SHUNT_LISTEN` exposes dependency-free Prometheus text metrics
for each managed `(owner, repo, base)` queue. `POST /webhook` accepts
Forgejo/Gitea events and wakes reconciliation promptly.

- `shunt_queue_depth` — PRs currently known in the in-memory queue, including
  active batches and queued bisection candidates.
- `shunt_active_batch` — `1` while a queue has a staging batch under gate test.
- `shunt_queue_oldest_age_seconds` — process-local age of the oldest PR currently
  known in the in-memory queue.
- `shunt_batches_started_total`, `shunt_pr_merges_total`,
  `shunt_bounces_total`, `shunt_staging_conflicts_total`, and
  `shunt_reconcile_errors_total`.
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

Logs are structured JSON on stdout, with stable fields such as `component`,
`owner`, `repo`, and `base` where they apply. Metrics are process-local and
restart when the process restarts; queue-age and time-in-queue observations
start when the current process first sees a PR, and persisted history remains
a roadmap item. Forge API rate limiting and health circuits are also
process-local, including when queue ownership is coordinated through Postgres.

`GET /status` exposes the process-local queue membership as JSON for lightweight
ops surfaces that need more detail than counters. `GET /status.html` serves the
same data as a small human-readable page.

The core JSON shape is stable: `active_batches` and `pending_batches` remain
`[][]int`. Three additive fields extend each queue object for richer consumers:

- `active_batch_states` — per-active-batch phase detail:
  `{prs, phase, phase_since}`. Phase is one of `waiting_gate`,
  `waiting_merge`, or `bisecting`.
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

## Deploy

Choose a published release containing the features you need. Set
`IMAGE_NAME` to its full image repository, `CHART` to the OCI chart URL
and `VERSION` to the published version without the leading `v`. The
packaged chart defaults to the image built for that release. The
container includes native `git` for staging merges.

```sh
cp examples/.env.example .env
$EDITOR .env
docker run --rm --env-file .env "${IMAGE_NAME:?}:${VERSION:?}"

helm install shunt "${CHART:?}" --version "${VERSION:?}" \
  --set config.instance=https://forge.example.com \
  --set token.existingSecret=shunt-bot
```

For a contribution branch, use an image built from the same commit.
The source chart defaults do not track branch builds. Set `image.repository`
and `image.tag` explicitly when installing from `./charts/shunt`.
For Kustomize, set `newName` and `newTag` in
[`deploy/kustomize/base/kustomization.yaml`](deploy/kustomize/base/kustomization.yaml)
before running `kubectl apply -k deploy/kustomize/base`.

- Kubernetes manifest: [`examples/kubernetes.yaml`](examples/kubernetes.yaml)
- Docker Compose: [`examples/docker-compose.yml`](examples/docker-compose.yml)

## Compatibility

- **Forgejo** — validated end to end on v15.x and Codeberg's v16 deployment.
  Both versions use the same status-triggered scheduled-merge flow.
- **Gitea** — shunt uses only the Gitea-compatible API surface (timeline
  comment types, branch protection, commit statuses, the scheduled-merge
  endpoint), so it is **expected** to work on Gitea ≥ 1.22. Not yet validated
  there — reports welcome.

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

- read repository, pull request, timeline, commit-status, and workflow-run state;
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
comments link to a public-safe forge URL instead of private infrastructure names.

## Status & roadmap

v0.4 is functional but young. Known limitations (opt-in durable state, polling
as a webhook backstop, single replica) and the plan to address them are tracked in
[`ROADMAP.md`](ROADMAP.md).

## License

[MIT](LICENSE).

## Operator controls

See [queue holds](docs/holds.md) for authenticated Hold, Unhold, Run now,
Drain, Resume and cancellation commands. These controls are off by default.
Enable a dedicated local database or use the queue's PostgreSQL store.
Failed Run now batches pause by default. Set `SHUNT_RUN_NOW_FAILURE=bisect`
to isolate failures automatically.
Review active decisions before disabling the feature or rolling back.

## Optional queue policies

All policies below are disabled by default. Helm uses the corresponding
camelCase keys under `config`. Configure the same policies on all replicas.

- `SHUNT_PR_DEPENDENCIES=true` accepts a line such as
  `Depends-On: #12, #34` in a PR body. References are local to the same
  repository and must have merged into the same base before staging.
  Invalid, cyclic, missing and unavailable prerequisites block admission.
  Shunt checks again before release.
- `SHUNT_SCHEDULE_ACTORS='{"org/app@main":{"users":["alice"],"bots":["builder"],"teams":[7]}}'`
  restricts scheduling for one repository and base. List the external
  merger account if it schedules PRs. The latest schedule must follow a
  push with the exact head SHA. A missing push record, ambiguous timeline,
  later push or withdrawal leaves the PR out of the queue. Other bases
  keep their existing behavior.
  Explain distinguishes `schedule_actor`, `stale_schedule`, `missing_push`,
  `ambiguous_schedule` and `withdrawn`. A failed team lookup leaves the
  decision unknown until a successful read.

The following limits require [operator storage](docs/holds.md). Replicas
share limits only when they use the same PostgreSQL store.

- `SHUNT_MAX_ACTIVE_TESTS=4` limits concurrent staging attempts across
  queues. Queues wait in request order. Set `SHUNT_RETRY_BUDGET=2` to allow
  two more reservations per identical queue and ordered head set per hour.
  A reservation can count even if the push fails. A busy attempt retains
  its slot. Interrupted reservations are checked against the forge.
  Topic discovery also checks reservations for queues it no longer manages,
  including after restart. Only the lease owner can release a matching slot.
  Pending cancellations still require confirmation on the original queue.
  A failure before Git attempts the push frees the unused slot and probe.
  The built-in stager records push intent after building the commit.
  Restart reclaims reservations interrupted before this point. Custom
  stagers record intent on entry. After an uncertain push, an empty list
  alone cannot prove completion. For a purged run with a pending cancellation,
  see [operator confirmation](docs/holds.md#confirmation). Restore forge
  access and re-enable a retired queue if necessary
  to reconcile pending cancellations. Drain queues before removing them.
- `SHUNT_INFRA_WORKFLOW=runner-check` selects a dedicated mandatory workflow
  from `SHUNT_REQUIRED_WORKFLOWS`. Only its `error` status signals an outage.
  Ordinary test failures retain normal isolation. A retry of the same
  ordered PRs and head SHAs counts once. Shunt backs off that group for
  the configured cooldown. When distinct affected groups reach
  `SHUNT_INFRA_THRESHOLD` (default 3), the queue pauses new
  attempts for `SHUNT_INFRA_COOLDOWN` (default 10m) and allows one probe.
  A running probe keeps its reservation even after another cooldown. On
  restart, Shunt checks the forge before replacing an interrupted probe.
  A successful probe clears the pause. An operator can use `reset-budget`
  with the current outage ID in `if_hold`, queue scope, decision ID and reason.

Use `shunt dry-run '{"owner":"org","repo":"app","base":"main"}'` with
operator credentials to inspect the next candidate batch. After a split,
only the first pending group is shown, including during drain. Missing
evidence for a later group does not hide this group. Heads awaiting
cancellation confirmation stay out of the candidate batch. The read-only
preview cannot reserve capacity, predict combined conflicts or authorize
a merge. Check the live gate before acting. The `shunt_cost_seconds`
histogram separates queue wait, observed workflow runtime (including
infrastructure errors), cancellation confirmation and elapsed time for
retired attempts. The `wasted` phase is a subset of `test`. It counts
observed workflow runtime for successful gates discarded before any member
was released or merged. It excludes unknown runtime and partial landings.
Use runner billing records for actual charges.

Before rollback, stop admission and let outstanding tests and cancellations
finish. Clear pauses and verify there are no active reservations before
changing limits. Older versions ignore these policies.
