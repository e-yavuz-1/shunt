# Forge integration tests

The forge client has an env-gated live integration harness. It is skipped by
default, so `go test ./...` and CI never require forge credentials or a running
Forgejo/Gitea instance.

Run it explicitly against a test instance and disposable repository:

```sh
SHUNT_FORGE_INTEGRATION=1 \
SHUNT_FORGE_INSTANCE=https://forge.example.com \
SHUNT_FORGE_TOKEN=<bot-token> \
SHUNT_FORGE_OWNER=<owner> \
SHUNT_FORGE_REPO=<repo> \
GOTOOLCHAIN=go1.26.12 go test ./internal/forge -run TestForgeIntegrationHarness -count=1 -v
```

Required variables:

| Variable | Description |
|----------|-------------|
| `SHUNT_FORGE_INTEGRATION` | Set to `1` to enable the live harness. |
| `SHUNT_FORGE_INSTANCE` | Forgejo/Gitea base URL. |
| `SHUNT_FORGE_TOKEN` | Bot API token with access to the test repo. |
| `SHUNT_FORGE_OWNER` | Repository owner or organization. |
| `SHUNT_FORGE_REPO` | Repository name. |

Optional flows:

| Variable | Description |
|----------|-------------|
| `SHUNT_FORGE_BASE` | Base-branch filter for open PRs; defaults to `main`. |
| `SHUNT_FORGE_PR_INDEX` | Fetch this PR and scan its issue timeline for scheduled auto-merge events. |
| `SHUNT_FORGE_STATUS_SHA` | Post a commit status to this SHA. Defaults to context `shunt-integration`, state `pending`. |
| `SHUNT_FORGE_STATUS_CONTEXT` | Override the status context used with `SHUNT_FORGE_STATUS_SHA`. |
| `SHUNT_FORGE_STATUS_STATE` | Override the posted status state. |
| `SHUNT_FORGE_STATUS_DESCRIPTION` | Override the posted status description. |
| `SHUNT_FORGE_STATUS_TARGET_URL` | Optional target URL for the posted status. |
| `SHUNT_FORGE_RUN_SHA` | Look up the latest Actions task status for this SHA. |
| `SHUNT_FORGE_RUN_BRANCH` | Optional branch filter for run-status lookup. |
| `SHUNT_FORGE_ALLOW_BRANCH_PROTECTION_WRITE` | Set to `1` to allow the branch-protection subtest to mutate repo settings. |
| `SHUNT_FORGE_BRANCH_PROTECTION_BRANCH` | Branch to pass to `EnsureBranchProtection` when writes are enabled. |
| `SHUNT_FORGE_BRANCH_PROTECTION_STATUS_CONTEXT` | Required status context for branch protection; defaults to `merge-queue`. |
| `SHUNT_FORGE_BRANCH_PROTECTION_BOT_USER` | Bot username to remove from the base push allow-list when writes are enabled. |
| `SHUNT_FORGE_LIVE_WRITE` | Set to `1` together with `SHUNT_FORGE_INTEGRATION=1` to enable the self-contained live write suites below. |
| `SHUNT_FORGE_BOT_USER` | Optional bot username for the staging push allow-list in the live cleanup suite; defaults to `merge-queue`. |

## Live admission and cleanup suites

`TestForgeAdmissionIntegration` (package `forge`) and
`TestEngineLiveCleanupIntegration` (package `engine`) run self-contained write
checks against a disposable repository and clean up their rules and branches:

- `ProtectedBranch` on a real rule created via the API must return its rule name,
  approval policy, and status check contexts (guards against branch-protection
  URL routes that return 404 and would otherwise look like an unprotected
  branch), and returns a zero rule for an unmatched branch.
- `CommitStatuses` returns the latest status per context after multiple posts
  on the same context.
- `cleanupBatch` retains a protected `mq/<base>/staging*` branch without logging
  `failed to delete staging branch` and still deletes an unprotected branch. The
  cleanup test refuses to delete a branch that matches an unexpected rule.

Run them with:

```sh
SHUNT_FORGE_INTEGRATION=1 \
SHUNT_FORGE_LIVE_WRITE=1 \
SHUNT_FORGE_INSTANCE=http://127.0.0.1:3000 \
SHUNT_FORGE_TOKEN=<bot-token> \
SHUNT_FORGE_OWNER=<owner> \
SHUNT_FORGE_REPO=<repo> \
SHUNT_FORGE_BOT_USER=<bot-user> \
GOTOOLCHAIN=go1.26.12 go test ./internal/forge ./internal/engine \
  -run '^(TestForgeAdmissionIntegration|TestEngineLiveCleanupIntegration)$' -count=1 -v
```

The GitHub Actions `forge-integration` job runs these suites against an
ephemeral Forgejo or Gitea container. Use only disposable repos for write-enabled
tests.

## Native batch test

CI creates a second private repository for `TestNativeBatchIntegration`.
Only set `SHUNT_BATCH_REPO` for this fixture. The test changes branch
protection, schedules three PRs and lets the forge merge them. The normal
live write flags are also required.

The repository runner executes `internal/engine/testdata/batch.yml` on
staging pushes. It reads all three changes at the exact staging SHA. With
tree verification enabled, Shunt must land all PRs in order, with each
merge based on the previous one. The test checks the run count and
staging SHA against the provider's Actions API. CI also counts executions inside the runner
in case the API omits attempt numbers. No external forge account is needed.

## Sustained queue test

Run the CI workflow manually with `queue_load=true` to create 72 open PRs
on each disposable forge. The first 44 are scheduled in groups of four.
Each staging push is followed by a commit on a different unscheduled PR.
The runner checks the cumulative changes at each staging SHA. The test
requires 11 distinct green staging runs, the original 44 heads merged in
order, matching Git trees and 28 remaining open PRs. Normal PR checks use
the three-PR fixture.
