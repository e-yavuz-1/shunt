package hold

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	bolt "go.etcd.io/bbolt"
)

type bucket interface {
	Get([]byte) []byte
	Put([]byte, []byte) error
	Delete([]byte) error
}

// SchemaLock serializes first startup across replicas. Send it with the DDL
// in one simple query so the transaction lock lasts through the migration.
const SchemaLock = "SELECT pg_advisory_xact_lock(hashtext('shunt.schema'));\n"

// OpenPostgres shares the checkpoint pool and fences operations with its
// queue leases. The caller retains ownership of the pool.
func OpenPostgres(db *sql.DB, holder string, threshold int) (*Store, error) {
	if db == nil || holder == "" || threshold < 0 {
		return nil, ErrInvalid
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := db.ExecContext(ctx, SchemaLock+`CREATE TABLE IF NOT EXISTS shunt_holds (
		queue bytea NOT NULL, name bytea NOT NULL, value bytea NOT NULL,
		PRIMARY KEY (queue, name))`); err != nil {
		return nil, err
	}
	return newStore(&backend{pg: db, holder: holder, threshold: threshold}), nil
}

func (s *Store) Shared() bool { return s.pg != nil }

func (s *Store) readPostgres(q Queue, holder string, state *State) error {
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	query := "SELECT (SELECT value FROM shunt_holds WHERE queue=$1 AND name=$2)"
	args := []any{q.key(), []byte("state")}
	if holder != "" {
		query += ` FROM shunt_queue_leases WHERE owner=$3 AND repo=$4 AND base=$5
			AND holder_id=$6 AND expires_at>clock_timestamp()`
		args = append(args, q.Owner, q.Repo, q.Base, holder)
	}
	var data []byte
	if err := s.pg.QueryRowContext(ctx, query, args...).Scan(&data); err != nil || data == nil {
		return err
	}
	return json.Unmarshal(data, state)
}

type pgBucket struct {
	ctx context.Context
	tx  *sql.Tx
	key []byte
	err error
}

func (b *pgBucket) Get(key []byte) []byte {
	if b.err != nil {
		return nil
	}
	var data []byte
	b.err = b.tx.QueryRowContext(b.ctx, "SELECT value FROM shunt_holds WHERE queue=$1 AND name=$2", b.key, key).Scan(&data)
	if b.err == sql.ErrNoRows {
		b.err = nil
	}
	return data
}

func (b *pgBucket) Delete(key []byte) error {
	_, err := b.tx.ExecContext(b.ctx, "DELETE FROM shunt_holds WHERE queue=$1 AND name=$2", b.key, key)
	return err
}

func (b *pgBucket) Put(key, data []byte) error {
	if b.err != nil {
		return b.err
	}
	_, err := b.tx.ExecContext(b.ctx, `INSERT INTO shunt_holds (queue, name, value) VALUES ($1, $2, $3)
		ON CONFLICT (queue, name) DO UPDATE SET value=excluded.value`, b.key, key, data)
	return err
}

func (s *Store) access(q Queue, write bool, fn func(bucket) error) error {
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.pg == nil {
		if !write {
			return s.db.View(func(tx *bolt.Tx) error {
				if b := tx.Bucket(q.key()); b != nil {
					return fn(b)
				}
				return nil
			})
		}
		return s.db.Update(func(tx *bolt.Tx) error {
			b, err := tx.CreateBucketIfNotExists(q.key())
			if err != nil {
				return err
			}
			return fn(b)
		})
	}
	ctx, cancel := context.WithTimeout(s.ctx, 5*time.Second)
	defer cancel()
	tx, err := s.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if write {
		var live bool
		err = tx.QueryRowContext(ctx, `SELECT true FROM shunt_queue_leases
			WHERE owner=$1 AND repo=$2 AND base=$3 AND holder_id=$4 AND expires_at>clock_timestamp() FOR UPDATE`,
			q.Owner, q.Repo, q.Base, s.holder).Scan(&live)
		if err != nil {
			return err
		}
	}
	b := &pgBucket{ctx: ctx, tx: tx, key: q.key()}
	if err := fn(b); err != nil {
		return err
	}
	if b.err != nil {
		return b.err
	}
	return tx.Commit()
}
