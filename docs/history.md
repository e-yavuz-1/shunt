# Read-only reports

Reports share the daemon's HTTP listener. Restrict access to it. Set a dedicated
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

The token enables `GET /explain?owner=org&repo=app&base=main` without
enabling operator controls. Explain reads current forge data and the latest
published queue order. The JSON operator form of `shunt explain` still
requires the operator ACL. Use different credentials for the two interfaces.
Set the CLI's `SHUNT_EXPLAIN_URL` to the HTTPS daemon URL or use the
default `http://127.0.0.1:8080`. The CLI refuses redirects.

## Retention and upgrades

Without [checkpoints](state.md), history is in memory. With Bolt or
PostgreSQL, attempts share the existing queue snapshot. No schema
migration or backfill is needed. Configure replicas identically and
query the current leader after reconciliation. Keep the poll interval
below the lease duration. PostgreSQL report reads check live ownership
without extending the lease. An expired lease or failed ownership check
makes the report unavailable. Attempts that cannot be
reattached to restored work are marked `interrupted`. A live sibling or the source of a queued retry
may temporarily exceed the retention count. Lowering the count can evict old
records on the next reconciliation. Disable compact titles before setting
the count to zero. This stops collection and hides the route but can
leave stored records intact. Back up checkpoints before a downgrade.
Earlier versions may drop the optional history on their next write.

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

The read-only CLI and HTTP endpoints return errors such as
`{"error":"invalid_filter"}`. Explain uses `explain_unavailable` for 404 and
503. Retiring a queue also invalidates reads still waiting for forge data.

| HTTP | Code | Recovery |
| --- | --- | --- |
| 400 | invalid_filter | Check missing, duplicate or unknown parameters |
| 401 | unauthorized | Check the reader secret |
| 404 | history_unavailable | Check the queue key, leader and report freshness |
| 410 | cursor_expired | Restart from the most recent page |
| 429 | report_busy | Wait for the current history read to complete |
| 503 | history_unavailable | Check the snapshot and server logs |


## Reading the result

Explain reports a completed split child awaiting an ordered decision as
`finalizing`. A hold takes precedence and returns `held` with the gate
outcome in `status`. Dry runs exclude both. When verifying a cumulative
staging result, Shunt can use earlier successful siblings from the same
root with the same ordered prefix and base. If that evidence has expired,
the comparison stays `unknown`.

Follow `previous` for a retry and `parent` for a split. The ordered
`members` retain the original heads after individual merges. References
can outlive their targets. `gate` describes testing, while `decision`
describes the attempt. Run and job details depend on the forge and the
checks evaluated. Missing information and truncated evidence
(`incomplete`) cannot establish success.

History checks queue ownership again before returning a page. If the
queue retires or changes leaders during a read, retry on the current leader.
A normal history read uses the published snapshot. With `verify=tree`,
Shunt reads the last native merge's tree for a single completed attempt
and reports `equal`, `different` or `unknown`. This read does not grant
merge permission or enable `SHUNT_VERIFY_MERGE_TREES`. Use the latter
to check every landed prefix. Only one reader request runs at a time.
