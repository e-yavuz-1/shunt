package hold

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Import copies every record from a stopped daemon in one transaction.
// Neither a running destination nor an existing hold store can be overwritten.
func (s *Store) Import(ctx context.Context, path string) error {
	if s.pg == nil || path == "" {
		return ErrInvalid
	}
	src, err := bolt.Open(path, 0600, &bolt.Options{ReadOnly: true, Timeout: time.Second})
	if err != nil {
		return err
	}
	defer src.Close()
	tx, err := s.pg.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if _, err := tx.ExecContext(ctx, "LOCK TABLE shunt_queue_leases, shunt_holds IN EXCLUSIVE MODE NOWAIT"); err != nil {
		return err
	}
	var busy bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT FROM shunt_holds)
		OR EXISTS (SELECT FROM shunt_queue_leases WHERE expires_at > clock_timestamp())`).Scan(&busy); err != nil {
		return err
	}
	if busy {
		return errors.New("destination has active leases or existing holds")
	}
	err = src.View(func(source *bolt.Tx) error {
		return source.ForEach(func(key []byte, b *bolt.Bucket) error {
			var q Queue
			if json.Unmarshal(key, &q) != nil || q.Owner == "" || q.Repo == "" || q.Base == "" {
				return ErrInvalid
			}
			return b.ForEach(func(k, v []byte) error {
				if v == nil {
					return ErrInvalid
				}
				_, err := tx.ExecContext(ctx, "INSERT INTO shunt_holds (queue, name, value) VALUES ($1, $2, $3)", q.key(), k, v)
				return err
			})
		})
	})
	if err != nil {
		return err
	}
	return tx.Commit()
}
