# Queue history design

## Existing evidence

[Design](design.md) describes the tested staging commit, native merge and
sticky PR comment. [Durable state](state.md) keeps work to retry. Explain
describes the current open set. None of those records alone preserves the
membership of a failed attempt once the queue splits. The
[frontier proposal](frontier-prd.md) describes future semantics. Only
events observed by the running engine belong in history.

## Decision

Keep history off by default. A positive SHUNT_TRACE_ATTEMPTS enables a
bounded journal per owner, repository and base. Random opaque batch and
attempt IDs identify logical work and individual builds independently of
the branch. Each record freezes the ordered PR numbers and exact head
revisions. Split children refer to a parent attempt. Retries refer to
a previous attempt. A changed composition starts new logical work.
An absent revision, workflow or link means evidence is unavailable.
A release decision and an observed merge are separate observations.

Capture local Git facts at staging time, and CI run identifiers from the
existing gate response. Keep historic commit messages by default. An
optional compact subject may change commit IDs, signatures and CI keys,
so it must never add a commit, change a tree or affect eligibility.
Only generated identifiers and counts belong in subjects. Keep untrusted
titles, provider links, payloads and branch names out of generated prose.

## Provider surface

| Source | Evidence used | Boundary |
| --- | --- | --- |
| Git | Base, ordered input heads, staging SHA and tree | Already integrated heads may create no commit |
| Forgejo and Gitea PR API | Number, head, merged flag, merge SHA when returned | A merged PR alone does not prove tree equality |
| Actions runs | ID and attempt on matching staging observations | The legacy task fallback can lack run identity |
| Existing PR comments and statuses | Staging links when configured | No additional comment, check context or push |
| Explain listener | Authenticated JSON and CLI history lookup | No new public endpoint or anonymous query |

The [integration harness](forge-integration-tests.md) requires an isolated
forge. Run names, commit rendering, hyperlinks and notification behavior
depend on provider version and workflow. No provider UI guarantee follows
from a mock. Keep the existing branch protection contracts.

### References and scope

[GitHub's queue documentation](https://github.com/github/docs/blob/main/content/repositories/configuring-branches-and-merges-in-your-repository/configuring-pull-request-merges/managing-a-merge-queue.md)
distinguishes a temporary merge group SHA from the source revision.
[Bors](https://github.com/rust-lang/bors) separates automatic and try
builds. These examples inform the separation of attempt and PR evidence.
Shunt continues to use its existing push gate.

Gitea's [queue types](https://github.com/go-gitea/gitea/blob/main/modules/structs/pull_merge_queue.go)
distinguish a PR head from a merge group.
[Actions](https://github.com/go-gitea/gitea/blob/main/modules/structs/repo_actions.go)
can expose an attempt number and display title. The [PR response](https://github.com/go-gitea/gitea/blob/main/modules/structs/pull.go)
can omit the merge commit. Treat each field as optional. For Forgejo,
use the existing client contracts and integration fixtures as the
baseline. Provider rendering and field availability across releases
still need live verification.

## Delivery and acceptance

1. Reuse the checkpoint transaction for local and PostgreSQL durability.
   In memory, retain only the current process lifetime. No second database,
   background publisher or required dashboard. Limit retained attempts and
   document the cost of serializing retained history.
2. Snapshot membership before mutation, associate decisions with the
   attempt and restore relationships on takeover. Do not infer blame or
   mark a failed staging push as a completed test.
3. Publish immutable views through the Explain reader credential. Scope
   every lookup to one queue. Allow PR, SHA, batch and attempt queries.
   Use authenticated pagination for large histories. Ordinary reads need no forge calls. An
   explicit final tree check can read one commit.
4. Compare disabled and enabled queue behavior, Git parents and trees,
   checkpoint recovery, retention, parallel splits and retries. Exercise
   invalid credentials and unknown queues. Benchmark small, medium and
   large batches, report unverified capabilities and defer GA until
   integration evidence and cost budgets are available.

## Operator guide

Enable history on a private Explain listener. Set a dedicated
`SHUNT_EXPLAIN_TOKEN` through a secret store. Its holder can read
**all managed queues**, including private PR numbers and revisions.
For separate trust domains use separate deployments and credentials.
Keep the listener behind TLS or loopback. Keep credentials out of URLs,
command arguments and access logs. Protect query logs as repository data.

Start with `SHUNT_TRACE_ATTEMPTS=8` for a small queue. Raise the count
for parallel bisection or frequent retries. Zero disables collection
and the history route. Set `SHUNT_PUBLIC_URL` to the HTTPS forge root
visible to users. For Helm, reference an existing secret with key `token`.

```yaml
config:
  traceAttempts: 32
  traceTitles: legacy
explainSecret:
  existingSecret: queue-reader
```

For HA, configure all replicas identically and use the existing
[PostgreSQL checkpoint](state.md#optional-queue-history). Query the
current leader after a successful reconciliation. A new leader can mark
active attempts from the previous snapshot as `interrupted` and restage.
No history is backfilled from the forge. Refer to the state guide before
downgrading or changing the retention setting.

### Find the evidence

Use the same token and `SHUNT_EXPLAIN_URL` as Explain. The CLI prints JSON.

```sh
shunt history org app main pr=42 limit=5
shunt history org app main commit="$staging_sha"
shunt history org app main attempt="$parent_id"
shunt history org app main attempt="$id" verify=tree
shunt history org app main batch="$batch_id" before="$next"
shunt explain org app main
```

HTTP clients send `GET /history?owner=org&repo=app&base=main&pr=42`
with the bearer token in the Authorization header. URL-encode each value.
Responses have `version: 1`, an `attempts` array ordered by submission
(newest first) and optional `next`. Use that value as the exclusive
`before` cursor with the same filters. The default page size is 10,
maximum 50. An empty array indicates no retained match. Filters are
exact and intersect. A commit can match the base, staging revision,
member head or observed merge revision. With a PR filter, head and
merge matches must belong to that PR.

| HTTP | Code | Recovery |
| --- | --- | --- |
| 400 | invalid_filter | Check missing, duplicate or unknown parameters |
| 401 | unauthorized | Check the reader secret |
| 404 | history_unavailable | Check the queue key, leader and report freshness |
| 410 | cursor_expired | Restart from the most recent page |
| 429 | report_busy | Wait for the current history read to complete |
| 503 | history_unavailable | Check the snapshot and server logs |

### Read an attempt

* `id` identifies one staging call. `batch` and `number` group repeated
  attempts with unchanged ordered membership when the predecessor is
  retained. Follow `previous` for retries and `parent` for splits. A
  child has its own batch and a one-based split position. Follow the
  parent recursively for deeper splits. Old references can outlive
  their records. A discarded split does not carry over to a fresh admission.
  An unconfirmed retry counts as a submission while its predecessor
  remains the active gate until a replacement is confirmed.
* `members` records the original order. Each item carries `pr` and
  `sha`. When available, `queued_at` is the first local observation of the
  PR in the queue, which can precede a head change. The optional `released_at` records a successful release to native
  auto-merge. Only a later observation of that head merged into the
  expected base adds `merged_at`. A partial landing may have both merged
  and unreleased members. Use `merged_sha` when available to find the
  resulting commit. It can differ from `staging_sha`.
* `stage` is a temporary branch. Prefer the exact SHA after branch
  cleanup. A forge can garbage-collect unreachable objects. `tree_sha`
  describes the local staging tree when available. For a single attempt,
  `verify=tree` requests a fresh comparison. This can issue one commit
  lookup for the last member of a fully landed, successful batch. Read
  `tree_comparison` as `equal`, `different` or `unknown`. Missing receipts,
  unexpected commit IDs and unavailable provider data yield `unknown`.
  A difference can reflect intervening changes to the base. An equal tree
  establishes content identity only. This read never grants merge authority.
* `gate` gives the last observed gate result. `runs` retains up to 256
  observed run ID and attempt pairs, with latest status per pair.
  `transitions` preserves up to 64 gate changes with observation times.
  Job evidence comes from the current attempt when the configured gate
  already reads jobs. When a poll skips a job lookup, history keeps jobs
  only for the same known run and attempt with unchanged workflow and
  status. An inconsistent job attempt marks the evidence incomplete.
  A duplicate job name is ambiguous. Missing evidence
  implies no result. Protect workflow and job names as repository data.
  A run with over 64 jobs or a name over 256 bytes omits job details
  and sets its own `incomplete` flag.
  `incomplete` signals overflow. An absent attempt means the provider
  supplied no positive attempt number. A run link appears only when
  its observed URL matches the configured HTTPS repository and run
  index. A matched run may be optional. The gate result remains
  authoritative. Polling can miss intermediate reruns and status changes.
* `reason` explains how an attempt began. `decision` records the queue
  outcome. A staging conflict identifies the PR that failed to apply.
  Neither conflict nor a parent gate failure proves individual fault.
  `staging_unknown` means staging did not return a confirmed revision.
  `retired` covers other exits such as revalidation. `started` and
  `ended` are Shunt observations, distinct from runner time. A missing
  end means the last snapshot still showed an active attempt.

Use Explain for current eligibility and hold history for operator
actions. This journal does not reconstruct unobserved provider events,
individual job logs, every admission decision or an audit trail.

### Titles and cost

The existing active PR comment includes a short batch hint and attempt
number. A validated HTTPS repository URL and full staging SHA turn that
hint into a commit link. Use the PR query to recover full IDs. With
`SHUNT_TRACE_TITLES=compact`, a new staging merge commit can read
`MQ-ABCDEFGHIJ 5 PRs split 1/2 attempt 2 P7 P8 P9 +2`. A single PR
can read `MQ-ABCDEFGHIJ 1 PR P7`. Short identifiers are hints only.
Subjects avoid mentions and issue references. No workflow name or
run title is changed by API. The default `legacy` keeps commit subjects.

Retention is a count per queue, up to 256. Active siblings remain visible
even above the count. Completed records are evicted oldest first by
submission order. Reads decode the retained journal. Changed history
is encoded into the normal checkpoint. Identical snapshots skip the write.
A change increases storage and
write cost with batch size and retention. Enabled staging may run two
extra local Git queries. History collection adds no polling loop or forge request. Compare `BenchmarkTrace` and `BenchmarkTraceStaging` with the
same workload and check checkpoint bytes, allocations, writes, list
calls and wall time before raising retention.

### Release note

Opt-in staging history and compact subjects are experimental. Existing
deployments retain legacy subjects and no history endpoint by default.
The opt-in PostgreSQL test rotates two engines through 40 lease acquisitions
with 44 members and 32 retained attempts. Run `BenchmarkTraceWarm` for
unchanged gate polling and `BenchmarkTrace` for new work. The rendering
test accepts `SHUNT_TEST_RENDER=1` and `SHUNT_TEST_RENDER_TOKEN` only
for a disposable forge on loopback port 3000. Verify provider rendering
and run links before rollout. The
checkpoint migration and rollback steps are in the state guide.
