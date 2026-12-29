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

The effective base branch rule must explicitly require `merge-queue` (or
the configured queue status). If shunt cannot verify that requirement, it
pauses admission and release. In single-repository mode, configure the
base rule yourself. In topic mode, shunt removes its bot from the base
branch's direct-push allow-list and refuses to override a shared rule.
It grants the bot direct-push access only to shunt-owned staging branches.
See [`docs/design.md`](docs/design.md) for details.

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
| `SHUNT_INSTANCE` | — (required) | Canonical forge base URL, e.g. `https://forge.example.com`. API redirects are rejected. |
| `SHUNT_TOKEN` | — (required) | Bot API token; see [Security posture](#security-posture) |
| `SHUNT_TOPIC` | — | Manage every repo with this topic (multi-repo mode) |
| `SHUNT_REPO` | — | `owner/repo` for single-repo mode (use this *or* `SHUNT_TOPIC`) |
| `SHUNT_BASE` | `main` | Protected base branch (single-repo mode) |
| `SHUNT_BOT_USER` | `mq-bot` | Bot username (for git auth + staging-branch push allow-list) |
| `SHUNT_BOT_EMAIL` | `<bot>@noreply.invalid` | Author email for staging commits |
| `SHUNT_STATUS_CONTEXT` | `merge-queue` | Required commit-status context |
| `SHUNT_MERGE_STYLE` | `merge` | Fallback method (`merge`, `squash`, or `rebase`) used only if shunt must restore a consumed auto-merge schedule. Normal landing keeps the method selected on the PR. |
| `SHUNT_MAX_BATCH` | `0` | Cap the initial rollup size (0 = unlimited) |
| `SHUNT_BATCH_LINGER` | `0` | Optional duration to wait before forming the first batch, allowing more ready PRs to accumulate (0 = disabled) |
| `SHUNT_BATCH_TARGET` | `0` | Start a lingering batch early once this many ready PRs are present (0 = wait the full linger window). |
| `SHUNT_BISECT_FANOUT` | `1` | Maximum concurrent bisection staging runs per queue. `1` preserves serial bisection. |
| `SHUNT_QUEUE_COMMENTS` | `false` | When true, maintain one sticky queue-status comment on each queued PR. Disabled by default to avoid extra write traffic. |
| `SHUNT_MAX_CONCURRENT_RECONCILES` | `1` | Maximum number of managed repos reconciled concurrently within a single poll tick. `1` (the default) preserves serial per-repo behaviour exactly and is safe for all deployments. Values greater than `1` improve throughput when many repos are managed and their reconciles are I/O-bound, but increase peak forge API usage proportionally. |
| `SHUNT_STATE_PATH` | — | Optional path to a local bbolt database for durable queue checkpoints. Leave empty for in-memory state. |
| `SHUNT_POSTGRES_DSN` | — | Optional Postgres DSN for durable queue checkpoints and replica coordination. Mutually exclusive with `SHUNT_STATE_PATH`; migrations are applied at startup. |
| `SHUNT_QUEUE_LEASE_TTL` | `45s` | Postgres queue-ownership lease duration (at least `1µs`); renewed at each tick and between requests on long scans. A work window lasts at most half the TTL. |
| `SHUNT_POLL_INTERVAL` | `10s` | Reconcile cadence |
| `SHUNT_PUBLIC_URL` | = `SHUNT_INSTANCE` | Base URL for the links written into PR comments (set when the bot reaches the forge over an internal URL) |
| `SHUNT_LOG_LEVEL` | `info` | Minimum JSON log level (`debug`, `info`, `warn`, or `error`). Invalid levels stop startup. |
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

Topic discovery configures bot-only protection for `mq/<base>/staging*` when
registering a queue or replacing it after a configuration change. If another
rule covers any part of this prefix first, registration fails. An existing
queue for the same repository and base keeps running. Refreshes with
unchanged settings skip this check. Place the bot-only rule before
overlapping rules.

Use this prefix only for shunt. The built-in client retains protected or
moved staging branches. It can remove an unprotected branch if the tip
still matches the staging commit.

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

## Observability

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
`owner`, `repo`, and `base` where they apply. Filter queue records by `event`
(e.g. `pr_blocked`, `checkpoint_restored`, `staged`, `gate_success`, `bisected`,
`batch_requeued`, `merge_released`, `merge_timeout`, `merge_restored`, or `landed`).
Shunt reports `merge_timeout` once per release even if recovery takes several polls.
Failed writes during release or recovery emit `merge_release_failed` or
`merge_recovery_failed`. The `operation` field identifies the failed step
(`claim`, `release`, `block`, `schedule`, `pending`, or `revoke`). The
`queue_status_not_required` warning means the base branch rule needs
to explicitly require the configured queue status. Runtime errors report
the HTTP status, cancellation, deadline or error type without raw Git or
driver output.
Use `staging_branch` and `staging_sha` to follow a test attempt and `pr` and
`head_sha` to follow a release. Set `SHUNT_LOG_LEVEL=debug` to see unscheduled
PRs during admission. Webhook wake logs carry the forge event in `webhook_event`
and use `event=webhook_received`.
`checkpoint_restored` reports `saved_active` and `saved_pending` from the
snapshot before any active groups return to the pending queue.
Each `batch_requeued` record identifies the original staging attempt.
When a PR is rejected, `bounced` reports whether the forge cancelled a
schedule (`cancelled=true`) or found none. If cancellation fails, look for
`cancel_failed` and check the schedule on the forge.

Metrics are process-local and
restart when the process restarts; queue-age and time-in-queue observations
start when the current process first sees a PR, and persisted history remains
a roadmap item. Forge API rate limiting and health circuits are also
process-local, including when queue ownership is coordinated through Postgres.

`GET /status` exposes the process-local queue membership as JSON for lightweight
ops surfaces that need more detail than counters. `GET /status.html` serves the
same data as a small human-readable page.

The core JSON shape is stable: `active_batches` and `pending_batches` remain
`[][]int`. The `activity` field is `active` for pending work, linger, tests
and native merge waits. Only a successful, current observation without work
reports `idle`. Between batches before the next admission scan, during
reconciliation, on a failed pass or lost ownership,
and after the lease deadline it is `unknown`. An ambiguous head or a release
from an earlier attempt also prevents an idle report. Treat a missing queue or
field as unknown. Read the current owner. A snapshot cannot reserve a slot
or prevent concurrent work.

Additional fields include:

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
otherwise it shows the active testing state directly. Only the PR released to
the forge shows as waiting for merge. A timed-out entry reports recovery
while shunt restores its schedule. Later PRs wait for the earlier entry.

Shunt keeps one sticky status comment per queued PR, identified by a stable
hidden marker, and edits that comment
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

Download a binary from the GitHub release, run the GHCR image, or deploy with
Helm/Kustomize. The container intentionally includes native `git` rather than a
pure-Go git library so staging merges match real Git behavior.

```sh
cp examples/.env.example .env
$EDITOR .env
docker run --rm --env-file .env ghcr.io/rbtr/shunt:0.8.0

helm install shunt oci://ghcr.io/rbtr/charts/shunt \
  --version 0.8.0 \
  --set config.instance=https://forge.example.com \
  --set token.existingSecret=shunt-bot

kubectl apply -k deploy/kustomize/base
```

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

Use HTTP(S) base URLs without credentials, queries or fragments for
`SHUNT_INSTANCE` and `SHUNT_PUBLIC_URL`. Use the final API host directly.
Keep tokens in your runtime secret store, never in the repository. The examples
use placeholders only; real tokens should be supplied through environment
variables, Docker secrets, Kubernetes Secrets, or an equivalent secret manager.

If `/webhook` is exposed beyond a trusted private network, set
`SHUNT_WEBHOOK_SECRET`; managed repository hooks use the same secret. Set
`SHUNT_PUBLIC_URL` when shunt reaches the forge over an internal URL so PR
comments link to the public forge URL. Run links under the configured
`SHUNT_INSTANCE` base use the public base, including its path prefix.
With a separate public base, malformed links and unexpected ports or paths
on the internal host fall back to the public staging commit. Links to
independent CI services keep their original URL.

## Status & roadmap

v0.4 is functional but young. Known limitations (opt-in durable state, polling
as a webhook backstop, single replica) and the plan to address them are tracked in
[`ROADMAP.md`](ROADMAP.md).

## License

[MIT](LICENSE).
