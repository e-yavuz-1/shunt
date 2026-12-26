// Package postgres provides a database/sql-backed Postgres queue checkpoint store.
package postgres

import (
	"context"
	"database/sql"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/hold"
)

// PostgresMigrationV1 creates the queue-state table used by Postgres.
//
//go:embed migrations/001_queue_state.sql
var PostgresMigrationV1 string

// PostgresMigrationV2 creates the queue-lease table used to coordinate replicas.
//
//go:embed migrations/002_queue_leases.sql
var PostgresMigrationV2 string

// PostgresMigrationV3 adds the checkpoint format version column.
//
//go:embed migrations/003_format_version.sql
var PostgresMigrationV3 string

// PostgresMigrationV4 adds the full-snapshot JSON column so no QueueSnapshot
// field can be silently dropped by a store that predates it.
//
//go:embed migrations/004_snapshot_blob.sql
var PostgresMigrationV4 string

type rowScanner interface {
	Scan(dest ...any) error
}

type sqlExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryRowContext(ctx context.Context, query string, args ...any) rowScanner
}

type activeBatchJSON struct {
	PRs                []pullRequestJSON `json:"prs"`
	StagingBranch      string            `json:"staging_branch"`
	StagingSHA         string            `json:"staging_sha"`
	BaseGeneration     int               `json:"base_generation"`
	Outcome            string            `json:"outcome,omitempty"`
	PhaseSince         time.Time         `json:"phase_since,omitempty"`
	MissingGateRetries int               `json:"missing_gate_retries,omitempty"`
}

type pullRequestJSON struct {
	Number  int    `json:"number"`
	HeadSHA string `json:"head_sha"`
}

type stdDB struct {
	db *sql.DB
}

func (s stdDB) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return s.db.ExecContext(ctx, query, args...)
}

func (s stdDB) QueryRowContext(ctx context.Context, query string, args ...any) rowScanner {
	return s.db.QueryRowContext(ctx, query, args...)
}

// Store stores queue snapshots in a Postgres database. Call ApplyMigrations
// before the first LoadQueue or SaveQueue.
type Store struct {
	db       sqlExecutor
	stateTbl string
	leaseTbl string
	initErr  error
}

// New returns a Postgres-backed Store using db. namespace (optional) suffixes
// the table names (shunt_queue_state_<ns>) so distinct tenants/forge
// instances never share queue-state rows. The caller owns opening and closing
// db, including registering the chosen Postgres driver. Store operations
// reject names outside [a-z0-9_] or too long for the generated index.
func New(db *sql.DB, namespace string) *Store {
	if db == nil {
		return &Store{}
	}
	stateTbl, leaseTbl := "shunt_queue_state", "shunt_queue_leases"
	if namespace != "" {
		stateTbl += "_" + namespace
		leaseTbl += "_" + namespace
		if strings.Trim(namespace, "abcdefghijklmnopqrstuvwxyz0123456789_") != "" || len(stateTbl+"_updated_at_idx") > 63 {
			return &Store{initErr: errors.New("state: postgres namespace must match [a-z0-9_]{1,30}")}
		}
	}
	return &Store{db: stdDB{db: db}, stateTbl: stateTbl, leaseTbl: leaseTbl}
}

// ApplyMigrations ensures the backing tables and indexes exist.
func (p *Store) ApplyMigrations(ctx context.Context) error {
	if err := p.ready(); err != nil {
		return err
	}
	names := strings.NewReplacer("shunt_queue_state", p.stateTbl, "shunt_queue_leases", p.leaseTbl)
	for _, migration := range []string{PostgresMigrationV1, PostgresMigrationV2, PostgresMigrationV3, PostgresMigrationV4} {
		if _, err := p.db.ExecContext(ctx, hold.SchemaLock+names.Replace(migration)); err != nil {
			return fmt.Errorf("state: apply postgres migrations: %w", err)
		}
	}
	return nil
}

// AcquireLease atomically acquires or renews a lease for key. It returns false,
// nil when another holder has an unexpired lease. A holder can renew its own
// lease, and a different holder can take over after expiry.
func (p *Store) AcquireLease(ctx context.Context, key checkpoint.QueueKey, holderID string, ttl time.Duration) (bool, error) {
	return p.lease(ctx, key, holderID, ttl, false)
}

// CheckUnmanaged rejects a newly acquired queue if this worker cannot
// enforce its holds. Only the default namespace supports shared controls.
func (p *Store) CheckUnmanaged(ctx context.Context, key checkpoint.QueueKey, holder string) error {
	if err := p.ready(); err != nil {
		return err
	}
	if p.leaseTbl != "shunt_queue_leases" {
		return nil
	}
	var installed bool
	if err := p.db.QueryRowContext(ctx, "SELECT to_regclass('shunt_holds') IS NOT NULL").Scan(&installed); err != nil || !installed {
		return err
	}
	q, err := json.Marshal(hold.Queue{Owner: key.Owner, Repo: key.Repo, Base: key.Base})
	if err != nil {
		return err
	}
	var raw []byte
	err = p.db.QueryRowContext(ctx, "SELECT value FROM shunt_holds WHERE queue=$1 AND name=$2", q, []byte("state")).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var state hold.State
	if err := json.Unmarshal(raw, &state); err != nil {
		return err
	}
	if len(state.Holds) == 0 && len(state.Pending) == 0 && len(state.Manual) == 0 && state.Release == nil && state.Drain == nil && state.Outage == nil {
		return nil
	}
	_, err = p.db.ExecContext(ctx, `UPDATE shunt_queue_leases SET expires_at=clock_timestamp()
		WHERE owner=$1 AND repo=$2 AND base=$3 AND holder_id=$4`, key.Owner, key.Repo, key.Base, holder)
	if err != nil {
		return err
	}
	return errors.New("active holds require shared hold storage")
}

// OwnsLease checks the current holder without extending its lease.
func (p *Store) OwnsLease(ctx context.Context, key checkpoint.QueueKey, holderID string) (bool, error) {
	if err := p.ready(); err != nil {
		return false, err
	}
	query := fmt.Sprintf(`SELECT EXISTS (SELECT 1 FROM %s
WHERE owner = $1 AND repo = $2 AND base = $3 AND holder_id = $4 AND expires_at > clock_timestamp())`, p.leaseTbl)
	var owned bool
	err := p.db.QueryRowContext(ctx, query, key.Owner, key.Repo, key.Base, holderID).Scan(&owned)
	return owned, err
}

// RenewLease extends only a live lease belonging to this worker.
func (p *Store) RenewLease(ctx context.Context, key checkpoint.QueueKey, holderID string, ttl time.Duration) (bool, error) {
	return p.lease(ctx, key, holderID, ttl, true)
}

func (p *Store) lease(ctx context.Context, key checkpoint.QueueKey, holderID string, ttl time.Duration, renew bool) (bool, error) {
	if err := p.ready(); err != nil {
		return false, err
	}
	if err := key.Validate(); err != nil {
		return false, err
	}
	if holderID == "" {
		return false, errors.New("state: queue lease holder ID is required")
	}
	if ttl < time.Microsecond {
		return false, errors.New("state: queue lease TTL must be at least one microsecond")
	}

	query := fmt.Sprintf(`
INSERT INTO %s (owner, repo, base, holder_id, expires_at)
VALUES ($1, $2, $3, $4, now() + $5 * interval '1 microsecond')
ON CONFLICT (owner, repo, base) DO UPDATE SET
    holder_id = EXCLUDED.holder_id,
    expires_at = EXCLUDED.expires_at
WHERE %s.holder_id = EXCLUDED.holder_id
   OR %s.expires_at <= now()
RETURNING expires_at
`, p.leaseTbl, p.leaseTbl, p.leaseTbl)
	if renew {
		query = fmt.Sprintf(`UPDATE %s SET expires_at = clock_timestamp() + $5 * interval '1 microsecond'
WHERE owner = $1 AND repo = $2 AND base = $3 AND holder_id = $4 AND expires_at > clock_timestamp()
RETURNING expires_at`, p.leaseTbl)
	}
	var expiresAt time.Time
	err := p.db.QueryRowContext(ctx, query, key.Owner, key.Repo, key.Base, holderID, ttl.Microseconds()).Scan(&expiresAt)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("state: acquire queue lease %s/%s@%s: %w", key.Owner, key.Repo, key.Base, err)
	}
	return true, nil
}

// SaveQueue upserts a complete queue snapshot.
func (p *Store) SaveQueue(ctx context.Context, snapshot checkpoint.QueueSnapshot) error {
	if err := p.ready(); err != nil {
		return err
	}
	if err := snapshot.Validate(); err != nil {
		return err
	}
	snapshot = snapshot.Clone()
	pending, err := json.Marshal(snapshot.Pending)
	if err != nil {
		return fmt.Errorf("state: marshal pending queue: %w", err)
	}
	active, err := json.Marshal(activeToJSON(snapshot.Active))
	if err != nil {
		return fmt.Errorf("state: marshal active batches: %w", err)
	}
	// The whole snapshot, verbatim. This is the source of truth on load; the
	// individual columns above are kept for external queries and the
	// updated_at index but never lose a field the way hand-picked columns do.
	full, err := json.Marshal(snapshot)
	if err != nil {
		return fmt.Errorf("state: marshal snapshot: %w", err)
	}
	var linger any
	if !snapshot.LingerSince.IsZero() {
		linger = snapshot.LingerSince.UTC()
	}
	guard, holder := p.writeGuard(ctx, 11)
	args := []any{snapshot.Key.Owner, snapshot.Key.Repo, snapshot.Key.Base, string(pending), string(active), linger, snapshot.BaseGeneration, snapshot.StagingSequence, snapshot.FormatVersion, string(full)}
	if guard != "" {
		args = append(args, holder)
	}
	result, err := p.db.ExecContext(ctx, fmt.Sprintf(`
INSERT INTO %s (
    owner, repo, base, pending, active, linger_since, base_generation, staging_sequence, format_version, snapshot, updated_at
) SELECT $1, $2, $3, $4::jsonb, $5::jsonb, $6, $7, $8, $9, $10::jsonb, now() WHERE TRUE %s
ON CONFLICT (owner, repo, base) DO UPDATE SET
    pending = EXCLUDED.pending,
    active = EXCLUDED.active,
    linger_since = EXCLUDED.linger_since,
    base_generation = EXCLUDED.base_generation,
    staging_sequence = EXCLUDED.staging_sequence,
    format_version = EXCLUDED.format_version,
    snapshot = EXCLUDED.snapshot,
    updated_at = now()
`, p.stateTbl, guard), args...)
	if err != nil {
		return fmt.Errorf("state: save queue %s/%s@%s: %w", snapshot.Key.Owner, snapshot.Key.Repo, snapshot.Key.Base, err)
	}
	return checkLeaseWrite(result, guard)
}

// Lock the matching lease row until the checkpoint statement commits.
// Standalone store users without a lease retain the original API.
func (p *Store) writeGuard(ctx context.Context, param int) (string, string) {
	holder, ok := checkpoint.LeaseHolder(ctx)
	if !ok {
		return "", ""
	}
	return fmt.Sprintf(`AND EXISTS (SELECT 1 FROM %s
WHERE owner = $1 AND repo = $2 AND base = $3 AND holder_id = $%d
AND expires_at > clock_timestamp() FOR UPDATE)`, p.leaseTbl, param), holder
}

func checkLeaseWrite(result sql.Result, guard string) error {
	if guard != "" {
		n, err := result.RowsAffected()
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("state: no checkpoint written under the current lease")
		}
	}
	return nil
}

// LoadQueue returns the stored snapshot for key. The boolean is false when the
// queue has no durable state yet.
func (p *Store) LoadQueue(ctx context.Context, key checkpoint.QueueKey) (checkpoint.QueueSnapshot, bool, error) {
	if err := p.ready(); err != nil {
		return checkpoint.QueueSnapshot{}, false, err
	}
	if err := key.Validate(); err != nil {
		return checkpoint.QueueSnapshot{}, false, err
	}
	var pendingRaw, activeRaw, snapshotRaw []byte
	var linger sql.NullTime
	var baseGeneration, stagingSequence, formatVersion int
	err := p.db.QueryRowContext(ctx, fmt.Sprintf(`
SELECT pending, active, linger_since, base_generation, staging_sequence, format_version, snapshot
FROM %s
WHERE owner = $1 AND repo = $2 AND base = $3
`, p.stateTbl), key.Owner, key.Repo, key.Base).Scan(&pendingRaw, &activeRaw, &linger, &baseGeneration, &stagingSequence, &formatVersion, &snapshotRaw)
	if errors.Is(err, sql.ErrNoRows) {
		return checkpoint.QueueSnapshot{}, false, nil
	}
	if err != nil {
		return checkpoint.QueueSnapshot{}, false, fmt.Errorf("state: load queue %s/%s@%s: %w", key.Owner, key.Repo, key.Base, err)
	}
	var pending [][]int
	if err := json.Unmarshal(pendingRaw, &pending); err != nil {
		return checkpoint.QueueSnapshot{}, false, fmt.Errorf("state: decode pending queue: %w", err)
	}
	var activeJSON []activeBatchJSON
	if err := json.Unmarshal(activeRaw, &activeJSON); err != nil {
		return checkpoint.QueueSnapshot{}, false, fmt.Errorf("state: decode active batches: %w", err)
	}
	var snapshot checkpoint.QueueSnapshot
	if len(snapshotRaw) > 0 {
		if err := json.Unmarshal(snapshotRaw, &snapshot); err != nil {
			return checkpoint.QueueSnapshot{}, false, fmt.Errorf("state: decode snapshot: %w", err)
		}
		// A pre-004 writer can update only the columns, leaving a stale snapshot.
		// PostgreSQL timestamps have microsecond precision.
		if snapshot.Key != key || snapshot.FormatVersion != formatVersion ||
			snapshot.BaseGeneration != baseGeneration || snapshot.StagingSequence != stagingSequence ||
			!snapshot.LingerSince.Truncate(time.Microsecond).Equal(linger.Time) ||
			!reflect.DeepEqual(snapshot.Pending, pending) || !reflect.DeepEqual(activeToJSON(snapshot.Active), activeJSON) {
			return checkpoint.QueueSnapshot{}, false, errors.New("state: snapshot conflicts with queue columns")
		}
	} else {
		snapshot = checkpoint.QueueSnapshot{
			FormatVersion:   formatVersion,
			Key:             key,
			Pending:         pending,
			Active:          activeFromJSON(activeJSON),
			BaseGeneration:  baseGeneration,
			StagingSequence: stagingSequence,
			LingerSince:     linger.Time,
		}
	}
	if err := snapshot.Validate(); err != nil {
		return checkpoint.QueueSnapshot{}, false, err
	}
	return snapshot.Clone(), true, nil
}

// DeleteQueue removes any durable state for key.
func (p *Store) DeleteQueue(ctx context.Context, key checkpoint.QueueKey) error {
	if err := p.ready(); err != nil {
		return err
	}
	if err := key.Validate(); err != nil {
		return err
	}
	guard, holder := p.writeGuard(ctx, 4)
	query := fmt.Sprintf("DELETE FROM %s WHERE owner = $1 AND repo = $2 AND base = $3", p.stateTbl)
	if guard == "" {
		_, err := p.db.ExecContext(ctx, query, key.Owner, key.Repo, key.Base)
		return err
	}
	// A missing checkpoint is a successful retry only for the live owner.
	// Lock and check the lease even when DELETE matches no rows.
	var live bool
	err := p.db.QueryRowContext(ctx, fmt.Sprintf(`
WITH owned AS (SELECT 1 WHERE TRUE %s),
removed AS (%s AND EXISTS (SELECT FROM owned))
SELECT EXISTS (SELECT FROM owned)`, guard, query), key.Owner, key.Repo, key.Base, holder).Scan(&live)
	if err != nil {
		return fmt.Errorf("state: delete queue %s/%s@%s: %w", key.Owner, key.Repo, key.Base, err)
	}
	if !live {
		return errors.New("state: no current lease for checkpoint deletion")
	}
	return nil
}

func (p *Store) ready() error {
	if p != nil && p.initErr != nil {
		return p.initErr
	}
	if p == nil || p.db == nil {
		return errors.New("state: nil postgres database")
	}
	return nil
}

func activeToJSON(in []checkpoint.ActiveBatchSnapshot) []activeBatchJSON {
	if in == nil {
		return nil
	}
	out := make([]activeBatchJSON, len(in))
	for i, active := range in {
		prs := make([]pullRequestJSON, len(active.PRs))
		for j, pr := range active.PRs {
			prs[j] = pullRequestJSON{Number: pr.Number, HeadSHA: pr.HeadSHA}
		}
		out[i] = activeBatchJSON{
			PRs:                prs,
			StagingBranch:      active.StagingBranch,
			StagingSHA:         active.StagingSHA,
			BaseGeneration:     active.BaseGeneration,
			Outcome:            active.Outcome,
			PhaseSince:         active.PhaseSince,
			MissingGateRetries: active.MissingGateRetries,
		}
	}
	return out
}

func activeFromJSON(in []activeBatchJSON) []checkpoint.ActiveBatchSnapshot {
	if in == nil {
		return nil
	}
	out := make([]checkpoint.ActiveBatchSnapshot, len(in))
	for i, active := range in {
		prs := make([]checkpoint.PullRequestSnapshot, len(active.PRs))
		for j, pr := range active.PRs {
			prs[j] = checkpoint.PullRequestSnapshot{Number: pr.Number, HeadSHA: pr.HeadSHA}
		}
		out[i] = checkpoint.ActiveBatchSnapshot{
			PRs:                prs,
			StagingBranch:      active.StagingBranch,
			StagingSHA:         active.StagingSHA,
			BaseGeneration:     active.BaseGeneration,
			Outcome:            active.Outcome,
			PhaseSince:         active.PhaseSince,
			MissingGateRetries: active.MissingGateRetries,
		}
	}
	return out
}
