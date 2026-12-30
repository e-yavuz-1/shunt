# Changelog

All notable changes to this project are documented here. The format is based on
[Keep a Changelog](https://keepachangelog.com/), and this project adheres to
[Semantic Versioning](https://semver.org/).

## [Unreleased]

### Added

- Report queue activity in JSON and HTML status, including native merge waits
  and unknown ownership.

### Fixed

- Keep a failed health probe from confirming a schedule or a missing resource.
- Wait for delayed native merge evidence within the original timeout. Withdraw
  a shared approval even when a stale checkpoint cannot prove the merge.
- Preserve unidentified approvals posted during testing. Recognize previous
  staging links and report failed status writes during recovery.
- Preserve other staging attempts' merge approvals when a gate fails.
  Retain pending work if a PR lookup returns inconsistent data.
- Report uncertain queue activity and show release and timeout recovery
  on the affected PR, including after a split.
- Reject mixed workflow run counters and check staging rule precedence.
- Reject redirected API calls, validate forge URLs and keep service
  configuration out of Git subprocesses.
- Apply the public forge address to run links on reruns and restarts.
- Report unknown activity between batches until admission confirms an empty queue.
- Retain staging branches when their tip has moved or cannot be verified.
- Retry legacy Actions task listings at 50 rows if the first page rejects 100.
- Check for newer Actions results when a short first page reports its own
  size as the total, including required workflows and task-only servers.

- Reject partial HTTP responses and contradictory task results before
  using them as evidence for a merge.
- Check the effective branch protection rule during discovery, including
  when an exact rule already appears configured.
- Preserve a newer grant during timeout recovery. After an interrupted
  revocation, require a fresh staging run before granting success again.
- Keep Git diagnostics separate from staging commit and tree IDs.
- Use the link from the final successful run when a rerun changes it
  before release.

### Changed

- Size the next shared-head scan from the open PR count and skip decoding
  PR descriptions when checking ownership. Stop retrying rejected ordering
  requests while refreshing the same batch.
- Reuse cleared PR storage across pages of the same scan on servers that
  limit page size. Every ownership check still reads all required pages.
- Read the native merge commit while checking for inherited approvals.
  Each subsequent release still checks all open PRs for shared heads.
- Reuse cleared buffers for open PR pages and avoid scanning twice when
  recovering a release whose PR closed, changed head or moved branches.
- Read fewer unrelated PRs when refreshing a batch of the oldest open
  PRs across page boundaries.
- Helm upgrades from topic discovery with both settings now require an
  explicit choice. Clear `config.repo` to keep discovery or `config.topic`
  to use a single repository. Offline rendering cannot inspect the old mode.
- Explain recovery from an unverified release, allow Docker to drain, expose
  missing queue ownership and isolate control heartbeats across upgrades.

- Preserve existing wildcard review rules during onboarding. Check single-repo
  protection at startup and leave unverified auto-merge grants to the operator.
- Allow other groups to progress when a gate exhausts its retries. Preserve
  ordered conflict decisions across restarts. Drain before downgrading or
  restore a pre-upgrade backup.
- Fetch staging heads together and configure the deadline with
  `SHUNT_STAGING_TIMEOUT`. Opt into negative schedule caching with
  `SHUNT_UNSCHEDULED_TTL` (off by default).
- Bound idle lease renewals, retain per-repository cooldowns and reclaim
  abandoned control slots. PostgreSQL routing adds a nullable last_seen column.
- Validate the literal queue check on the target branch during admission
  and release. Keep the branch rule enabled on the forge.
- Preserve release links in the public Go adapter. Keep lease renewals
  active between polls and drain work on shutdown.
- Bound Git operations, cancellation evidence age and inconclusive gate
  retries. Avoid cloning unrelated branches and report unexpected parents.
- Require PostgreSQL for multiple Helm replicas. Custom PostgreSQL namespace
  names must match `[a-z0-9_]{1,30}`. Before upgrading, check which tables an
  older build actually used. Resolve collisions offline and select the verified
  name explicitly. The daemon's default tables are unchanged.
- Rehearse upgrades and backup restores from r2, r6 and r7. Require the full
  CI workflow before publishing release artifacts.

- Failed Run now batches default to a hold for review. Set
  `SHUNT_RUN_NOW_FAILURE=bisect` to keep automatic splitting.
- With operator controls enabled, check for shared heads across branches
  before release. This can require an extra paginated scan per release.
- Reject conflicting staging event metadata and keep manual workflow runs
  from satisfying staging push checks.

- Queue comments reuse admission results while the queue is idle or
  waiting for a batch. Monitor `queue_comment_sync_failed` for acknowledgement
  errors previously logged as `queue_ack_failed`.
- Structured logs identify events and staging attempts. Webhook consumers
  should read the incoming event type from `webhook_event` instead of `event`,
  which now identifies the Shunt event (`webhook_received`).
- **Go API migration** for applications using `mq`. Implement
  `ForgeClient.BranchHead` and `ForgeClient.CommitStatuses`, and supply
  the merge commit and its first parent in `GetPR`. Add `baseAnchor`
  between `base` and `stagingBranch` in `Stager.BuildStaging`. Build on
  the supplied anchor when present and check each fetched head against
  `MergedRef.ExpectedSHA`. Use keyed literals for the extended structs.
- Back up queue state before upgrading. PostgreSQL stores the full queue
  snapshot and reads older rows from the existing columns. Shunt can
  restage work when saved evidence is stale or from an older format.

### Added

- Add optional read-only Explain and attempt history with bounded retention,
  native merge evidence and compact staging titles.
- Share staging slots, bound retries and report queue resource timings.

- Preview the next candidate batch and known mergeability without staging.

- Optionally wait for same-branch PR dependencies before staging and release.

- Explain queue eligibility and next steps on demand through the CLI or API.

- Limit schedule actors by repository and target branch with full head checks.

- Configure alternative staging checks alongside mandatory workflows and jobs.

- Optionally pause staging on repeated errors from an infrastructure workflow.

- Drain admitted batches and resume a queue independently of operator holds.

- Operators can end one batch linger window with `shunt run-now`.

- Pause queues, batches, PRs or exact heads through the API, CLI or
  signed PR comments. Configure access, expiry, quarantine and signed
  notifications with [operator controls](docs/holds.md). All are opt-in.
- Store holds in a dedicated local file or share them through PostgreSQL.
  Upgrade every replica before enabling shared controls. Stop all writers
  before importing local decisions. Back up the original file and database
  before upgrading. Older versions cannot read timestamped failure counters.
- Restrict staging cancellations to selected workflows. Operators can
  cancel a specific run with a reason and optionally hold its head.
- Optionally guard rejected heads, check merge trees and handle external merges.
- Require successful staging workflows and named jobs with
  `SHUNT_REQUIRED_WORKFLOWS` and `SHUNT_REQUIRED_JOBS`. Both default to off.
- Set the minimum daemon log level with `SHUNT_LOG_LEVEL` or the Helm chart's
  `config.logLevel` value. The default remains `info`.
- Log PR admission decisions with the head SHA and any blocking CI check.
  Unscheduled PRs found during admission scans now log at debug level.
- Log retry reasons and affected PRs. Add `first_path`, `second_path` and
  `conflict_pr` alongside existing batch split fields.
- Report native merge duration when available. Log timeouts at warning level
  before recovery and distinguish restoration, failure and retry exhaustion.
- Log restored queue counts, checkpoint discard reasons and failed operations.
- Optionally label waiting, testing and confirmed merged PRs. Set
  `SHUNT_QUEUED_LABELS`, `SHUNT_TESTING_LABELS` or `SHUNT_MERGED_LABELS`
  to comma-separated names of existing repository labels.
- Print the build revision with `shunt --version` before reading configuration.
  Fork builds use the upstream version followed by a revision such as `-r1`.

### Fixed

- Refresh waiting windows after hold changes during admission. Process Run now
  without waiting for unrelated PR histories while retaining shared-head checks.

- Check the latest staging attempt and complete evidence pages before
  accepting a gate. Keep distinct task links across page boundaries.
- Recheck the schedule before cancelling a PR. Withdraw a shared head's
  inherited success only when it matches the staging attempt.
- Log a native merge timeout once across recovery polls and distinguish
  saved checkpoint counts from resumed work.

- In default mode, update PR comments when the forge returns 50 or more comments
  on every page with a matching total. Reject missing or duplicate comment
  IDs before writing.
- Follow PR timelines past page-local counts so late scheduling, cancellation
  and rescheduling events determine queue membership.

- Recognize Gitea Actions run identifiers and distinguish a completed run
  from a successful one when checking the staging branch.
- Preserve other staging decisions and withdraw owned successes on retarget.
  Skip shared heads with an external merger or rejected-head protection.
- Keep manual recovery holds scoped to the attempted heads across restarts.
  Keep unrelated automatic batches separate from withdrawn manual requests.
- Track distinct workflow attempts and wait for running siblings before
  replacing a partially held batch, including after an alternative gate passes.
- Align previews and queued labels with admission. Recover gate outcomes and
  cumulative merge evidence in history. Recheck ownership on history reads.
- Retry failed withdrawals and rejections without replacing newer decisions.
  Restore confirmed merge events and labels when later heads change.
- Show probe candidates when the outage cooldown expires.
- Reject ambiguous run ordering and incomplete strict workflow listings.
- Recover withdrawn releases with tree verification off. Preserve unrelated
  commit statuses and retry the remaining PRs after an ownership change.
- Wait for sibling workflows during a partial hold and follow paginated
  commit statuses before evaluating required checks.
- Refresh approvals, schedules and staging results after the shared-head
  scan. Reject inconsistent listings and older workflow attempts.
- Recheck operator access before cancellation. Preserve active test slots
  at timeout and accept long generated batch IDs during Hold import.
- Keep verified merge evidence after a restart with a changed batch.
  Preserve speculative retry links and reject stale operator reports.
- Keep operator commands and slot cleanup available during verification
  holds. Prevent failed manual runs from replaying after unhold.
- Preserve retry and split history, invalidate reads on queue retirement
  and support Helm upgrades with older report settings.

- Verify staging and native merge trees with Git when enabled. Hold the
  queue on missing evidence or a mismatch instead of retesting the suffix.
- Keep tracking accepted cancellation requests until the run stops.

- Preserve pending cancellations, merge retry budgets and deferred conflicts
  across restarts. Check ownership before sending obsolete-run cancellations.
- Recover interrupted releases and operator cancellations on takeover.
  Require a matching hold identity with `SHUNT_REQUIRE_IF_HOLD=true`.
- Keep equivalent required checks stable across configuration changes.
  A checkpoint with an older, noncanonical policy may restage once.
- Stop paginated forge reads when a response body repeats, including
  cycles across several pages. Report an error instead of using partial data.
- Check PR heads once after both gate lookups. Defer failed label
  updates on tracked PRs to the next reconcile. Reuse the catalog for
  up to 30 seconds when a configured label is missing.
- Give waiting and testing labels priority under sustained load while
  reserving capacity for confirmed merges. Ignore obsolete scan results
  after a merge and recheck withdrawals before retrying waiting labels.
- Recheck staged heads and required checks before releasing a PR. Recover
  ordered bisection work across restarts and renew ownership during slow scans.
- Keep confirmed merge labels pending until delivery. Reconcile label drift
  on tracked PRs and cancel obsolete updates when a lease renewal fails.
- Allow recovery after a cancelled health probe without extending the outage.

## [0.13.0] - 2026-08-12

### Fixed

- Never-mergeable PRs (approval-blocked, changes-requested, or conflicted) no
  longer loop through the queue forever. `readyNumbers` now consults the
  base-branch review policy before admission: when the protection rule requires
  approvals or blocks on reviews, a PR barred by it — insufficient official
  approvals, a live official changes-requested review, or an outstanding
  official review request — is refused entry entirely, before any staging or CI
  run. Repos without a protection rule admit PRs unchanged; approval semantics
  mirror Forgejo's merge gate (official, non-dismissed, and non-stale when
  configured).
- As a safety net for PRs that become unmergeable after admission (e.g. a
  review lands while already staged), the engine tracks consecutive
  native-merge timeouts keyed by PR head SHA. After two timeouts on the same
  head, the PR is bounced via the normal bounce path — auto-merge cancelled,
  terminal "Bounced from merge queue" outcome — so it leaves the queue instead
  of being requeued indefinitely. The first timeout still gives a slow-but-
  healthy merge one retry; a successful merge clears the strike.

## [0.12.0] - 2026-08-12

### Added

- Public merge-queue engine package (`mq`): external consumers can import the
  engine, its types, and adapters without depending on `internal/` packages.
  Exports `Config`, `Engine`, `ForgeClient`, `Stager`, type aliases
  (`PullRequest`, `AutomergeState`, `CommitStatus`, `MergedRef`), plus
  adapter/stager bridges.
- Public queue-state store (`mq/checkpoint`) with a Postgres-backed
  implementation (`mq/checkpoint/postgres`): hosts can wire durable checkpoint
  and lease persistence without importing internal packages. Store and lease
  tables are namespaced per tenant (`New(db, namespace)` →
  `shunt_queue_state_<ns>`) so distinct tenants sharing a repo identity never
  collide on the same rows.
- Optional metrics: the forge client is abstracted behind an interface and
  metrics collection can be omitted, simplifying embedding in hosts that do
  not expose Prometheus.
- Native-merge grace window: after releasing a PR to the forge's scheduled
  auto-merge, `land()` polls for the merge within a bounded window (default
  30s) so a whole batch can land within one tick when the forge merges
  promptly, instead of waiting a full poll interval per PR.

### Fixed

- Staging branches are now deleted on every terminal batch path — landing,
  skip, bounce, eviction, and requeue — via a single `cleanupBatch` helper
  (`removeActive` + best-effort `DeleteBranch`). This closes the leak on the
  early-return paths in `land()` (state change, head change, cancelled
  auto-merge, native-merge recovery) and on the eviction/requeue paths, where
  the branch previously survived.

## [0.11.0] - 2026-08-02

### Fixed

- Dangling merge-queue staging branches: `land()` now deletes the staging
  branch after all PRs in a batch have landed, and `bisectOrBounce()` deletes
  it immediately after `removeActive()` when a batch fails or bounces, covering
  both success and failure paths.

### Added

- Forgejo-native approval admission gate in `readyNumbers`: PRs entering the
  queue are validated against Forgejo's merge requirements (required reviews,
  status checks) via `ScheduleAutomerge`. Forgejo rejects (422) PRs that do not
  meet these requirements; already-scheduled PRs are accepted (409). Bounced or
  cancelled PRs (no automerge scheduled) are skipped without re-calling
  Forgejo, preventing infinite bounce loops during checkpoint recovery.
- Per-engine lifecycle wrapper (`managedEngine`) carrying a lifetime context and
  mutex. `Refresh()` now cancels the old engine's context and drains any
  in-flight `Reconcile()` call before replacing or removing the engine, closing a
  stale-checkpoint-write race that would have become exploitable once concurrent
  ticks were enabled.
- Bounded concurrent tick support via `SHUNT_MAX_CONCURRENT_RECONCILES` (default
  `1`, preserving today's serial behaviour exactly). Values greater than `1` let
  independent repo queues reconcile in parallel within one poll cycle, bounded by
  an errgroup semaphore. The at-most-one-concurrent-`Reconcile`-per-engine
  invariant is enforced with a per-engine `sync.Mutex`; a skipped tick logs a
  warning rather than blocking.
- Context propagation: each `Reconcile()` call derives its context from both the
  process shutdown signal and the engine's own lifetime context so that either a
  SIGTERM or an engine replacement cancels in-flight work promptly.

### Added

- Four new Prometheus histograms: `shunt_linger_seconds` (batch-linger window
  duration), `shunt_gate_seconds{outcome}` (gate run duration),
  `shunt_native_merge_seconds` (forge auto-merge wait), and
  `shunt_reconcile_seconds` (per-queue `Reconcile` call duration). Labels are
  `{owner, repo, base}`; no high-cardinality PR-number labels are added.
- Per-active-batch phase tracking in the engine: phases `waiting_gate`,
  `waiting_merge`, and `bisecting` are set on staging and on gate-outcome
  transitions, and are exposed in the JSON `/status` response.
- Three additive fields in the `/status` JSON per-queue object
  (`active_batch_states`, `linger_since`, `config`). The existing
  `active_batches` and `pending_batches` fields remain `[][]int` and are
  unchanged; existing consumers continue to work without modification.
- `active_batch_states` carries per-batch `{prs, phase, phase_since}` for
  consumers that want richer queue state.
- `linger_since` (RFC3339) is present while the queue is in the
  batch-linger accumulation window.
- `config` exposes the safe resolved configuration subset: `config_source`
  (`"repo"` or `"default"`), `base`, `merge_style`, `max_batch`,
  `batch_linger`, `batch_target`, and `bisect_fanout`. Sensitive fields
  (`token`, `instance_url`, `webhook_secret`, `bot_email`, `lease_holder_id`)
  are intentionally excluded.

## [0.8.0] - 2026-07-21

### Security

- Bumped the indirect `golang.org/x/text` dependency (pulled in via
  `jackc/pgx/v5`) to v0.39.0, fixing
  [GO-2026-5970](https://pkg.go.dev/vuln/GO-2026-5970), an infinite loop on
  invalid input reachable through `sql.DB.ExecContext` in the Postgres
  checkpoint backend.

### Added

- Sticky queue comments now acknowledge queued auto-merge requests during batch
  linger and distinguish retries/requeues from terminal outcomes.

### Changed

- Queue comment copy now explains the separate sticky status and durable outcome
  comments maintained for a PR.

## [0.7.0] - 2026-07-17

### Added

- Postgres-backed queue ownership leases, renewed at each reconciliation tick,
  to coordinate a queue across replicas. A takeover reloads durable state and
  re-stages active work.

### Changed

- Forge outage and rate-limit cooldowns now quietly defer queue work and
  multi-repository discovery until the process-local Forge client recovers.

## [0.6.0] - 2026-07-17

### Fixed

- Delegated final landing to the forge's scheduled auto-merge worker and
  released passing PRs one at a time.
- Requeued PRs when native auto-merge consumed a schedule without completing
  the merge.
- Removed the shunt bot from managed base-branch push allow-lists; it now needs
  direct-push access only to `mq/...` staging branches.
- Kept Git's askpass helper available when inherited credential configuration
  disables interactive credentials.
- Stopped orphaned schedule events and repeated reconciles from creating
  duplicate terminal comments.

## [0.5.0] - 2026-07-11

### Added

- shunt now creates bot-only branch protection for its `mq/<base>/staging*`
  staging refs.

### Changed

- Staging refs are immutable per attempt and retained for audit/debug links
  instead of being force-pushed and deleted between queue runs.

### Fixed

- Active staging batches are abandoned and re-staged as soon as a queued PR's
  head changes, instead of waiting for the stale gate run to finish.
- Build and release toolchains now require Go 1.25.12, which includes the latest
  standard-library security fixes for the supported Go 1.25 line.

## [0.4.1] - 2026-06-26

### Fixed

- Managed webhook setup now adopts same-URL Forgejo-typed JSON hooks instead of
  creating a duplicate Gitea-typed hook.

## [0.4.0] - 2026-06-25

### Added

- Structured JSON logging with stable fields for daemon lifecycle, webhook,
  manager, and queue events.
- JSON `/status` endpoint with safe process-local queue identity, depth, and
  active/pending PR-number batches, complementing `/metrics` and optional
  sticky PR comments.
- Human-readable `/status.html` page for the same process-local queue status
  data exposed by `/status`.
- Optional managed repository webhook setup via `SHUNT_WEBHOOK_URL`, reusing the
  existing admin token to create or update shunt-owned hooks.
- Source PRs now receive explicit terminal queue feedback: landed, rejected,
  skipped/requeued, and merge-error outcomes include commit statuses, durable
  comments, and staging debug links when available.
- Optional bbolt queue checkpoint storage via `SHUNT_STATE_PATH`, preserving
  pending candidates, active batch metadata, linger state, and bisection counters
  across restarts; restored active batches are re-staged before landing.
- Optional Postgres queue checkpoint storage via `SHUNT_POSTGRES_DSN`, including
  startup migration application.
- Process-local queue-age gauge and time-in-queue histogram metrics for PRs that
  merge, bounce, or drop out of the in-memory queue.
- Local burn-in test coverage that drives the engine through real native-git
  staging, failed batch bisection, bad-PR bounce, and good-PR landings.

### Fixed

- Reconcile, checkpoint, forge API, and git staging operations now receive the
  process context so shutdown can cancel in-flight work cleanly.
- Forgejo Actions readiness now prefers the run-level aggregate status before
  falling back to task aggregation, avoiding early landings while dependent jobs
  are still being materialized.

### Changed

- Raised the minimum supported Go version to 1.25 and added CI race/vulnerability
  checks.

## [0.3.0] - 2026-06-23

v0.3.0 adds the first operational hardening layer on top of the v0.2 queue:
webhook-driven wakeups, per-repository configuration, safer staging cleanup,
and clearer queue visibility. It also fixes Forgejo task-status aggregation so
multi-job checks are interpreted correctly.

### Added

- `/webhook` endpoint support for auto-merge, pull-request, review, status, and
  push events. Webhooks wake reconciliation promptly while the poll loop remains
  as a backstop.
- Per-repository `.shunt.yml` overrides for status context, merge style, max
  batch size, batch linger/target, bisection fan-out, and managed base branch.
- Opt-in sticky queue-status PR comments via `SHUNT_QUEUE_COMMENTS=true`,
  updating one bot-owned comment per queued PR instead of spamming new comments.
- Startup cleanup for stale shunt-owned staging branches left behind by prior
  processes.
- Operator guidance for Forgejo/Gitea behaviors that commonly affect queue
  correctness.

### Fixed

- Forgejo action-task aggregation now treats a commit as successful only when
  all relevant task statuses have succeeded, avoiding false positives from
  mixed job results.

## [0.2.0] - 2026-06-22

v0.2.0 is the first post-launch hardening release. It focuses on queue
correctness under real traffic, intentional batching, observability, and broader
Forgejo/Gitea merge-method support.

### Added

- Prometheus `/metrics` endpoint with queue depth, active batch presence,
  batches started, PR merges, bounces, staging conflicts, reconcile errors, and
  terminal gate outcome counters.
- Configurable batch accumulation via `SHUNT_BATCH_LINGER` and
  `SHUNT_BATCH_TARGET`.
- Configurable bisection fan-out via `SHUNT_BISECT_FANOUT`, allowing independent
  failing-batch subtrees to test concurrently while preserving ordered landing.
- `SHUNT_MERGE_STYLE=squash` and `SHUNT_MERGE_STYLE=rebase` support, alongside
  the existing merge-commit behavior.

### Changed

- Staging conflicts now preserve queue order: if a later PR conflicts with an
  earlier batch-mate, shunt tests the earlier prefix first and retries the
  conflicting suffix against the real current base before bouncing anything.
- PR heads are revalidated immediately before setting the required status and
  merging, closing the mid-test update race.
- Roadmap and design documentation now describe the current batching,
  bisection, metrics, and merge-method behavior.

## [0.1.0] - 2026-06-21

Initial release.

### Added

- Rollup-batch + **bisection** merge queue for Forgejo (Gitea-compatible API).
- Auto-merge-button trigger — PRs enter the queue via "Merge when checks
  succeed", detected from the PR timeline. No bot commands.
- Status-gated native merge landing (sets a required `merge-queue` commit status
  then merges via the API); bisection isolates the bad PR(s) on gate failure.
- Multi-repo discovery by topic, with automatic branch-protection setup.
- Single static binary + container image; `/healthz` endpoint.
- Release packaging for downloadable binaries/checksums, multi-arch GHCR
  images, an OCI Helm chart, and Helm/Kustomize install manifests.
- Mock-driven unit tests for the bisection state machine.

### Security

- Git remotes are kept credential-free; staging pushes authenticate through
  non-interactive Git credential prompts instead of embedding tokens in clone
  URLs.

[Unreleased]: https://github.com/rbtr/shunt/compare/v0.13.0...HEAD
[0.13.0]: https://github.com/rbtr/shunt/compare/v0.12.0...v0.13.0
[0.12.0]: https://github.com/rbtr/shunt/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/rbtr/shunt/compare/v0.9.0...v0.11.0
[0.9.0]: https://github.com/rbtr/shunt/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/rbtr/shunt/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/rbtr/shunt/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/rbtr/shunt/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/rbtr/shunt/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/rbtr/shunt/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/rbtr/shunt/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/rbtr/shunt/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/rbtr/shunt/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/rbtr/shunt/releases/tag/v0.1.0
