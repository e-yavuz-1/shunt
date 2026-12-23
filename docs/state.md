# Durable queue state

shunt can persist queue checkpoints with either the local bbolt implementation
enabled by `SHUNT_STATE_PATH` or the Postgres implementation enabled by
`SHUNT_POSTGRES_DSN`. Leave both unset to keep in-memory queue state, and do not
set both at once.

The Postgres store persists one snapshot per `(owner, repo, base)` queue in
`shunt_queue_state`:

- pending candidate batches (`pending` JSONB)
- active staging batches, including PR numbers, tested head SHAs, staging branch/SHA, base generation, and terminal outcome (`active` JSONB)
- batch-linger start time
- base generation and staging branch sequence counters

When `SHUNT_POSTGRES_DSN` is set, shunt opens the DSN with pgx's `database/sql`
driver and applies the embedded migration at startup before using the store. Keep
the DSN in a runtime secret store rather than in repository files.

## Optional queue history

[History](history.md) shares the checkpoint key and write transaction.
Postgres migration 006 adds a nullable `trace` JSONB column to each queue
table. Local snapshots use an optional `trace` field. Existing snapshots
without it start with no history. No extra database request is needed to
save an attempt. Each changed checkpoint carries its retained journal,
so choose the retention count with the largest expected batch in mind.

A restored journal reflects the last successful checkpoint. Events after
that point can be lost on a crash. Without a checkpoint store, a restart
loses history. Disabling collection stops publication and keeps any
previously loaded journal in the checkpoint. Treat backups as repository
data and restore only into the same forge and queue namespace.

Upgrade every replica before enabling history. Before rolling back, drain
queues and back up the store. Older binaries can drop history when they
replace or delete checkpoints. Leave the nullable column in place.
