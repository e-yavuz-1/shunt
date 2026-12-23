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
   Use authenticated pagination for large histories. No new forge calls
   or metric dimensions for historical reads.
4. Compare disabled and enabled queue behavior, Git parents and trees,
   checkpoint recovery, retention, parallel splits and retries. Exercise
   invalid credentials and unknown queues. Benchmark small, medium and
   large batches, report unverified capabilities and defer GA until
   integration evidence and cost budgets are available.
