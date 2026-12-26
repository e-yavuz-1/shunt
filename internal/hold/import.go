package hold

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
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
			if string(key) == "staging-capacity" {
				var c capacity
				if json.Unmarshal(b.Get([]byte("slots")), &c) != nil || len(c.Active) > 0 {
					return errors.New("drain active tests before importing capacity")
				}
				return b.ForEach(func(k, v []byte) error {
					if string(k) != "slots" {
						var h retryHistory
						if !strings.HasPrefix(string(k), "retry:") || json.Unmarshal(v, &h) != nil || h == nil {
							return ErrInvalid
						}
					}
					_, err := tx.ExecContext(ctx, "INSERT INTO shunt_holds (queue, name, value) VALUES ($1, $2, $3)", key, k, v)
					return err
				})
			}
			var q Queue
			if json.Unmarshal(key, &q) != nil || q.Owner == "" || q.Repo == "" || q.Base == "" {
				return ErrInvalid
			}
			return b.ForEach(func(k, v []byte) error {
				if v == nil || !validRecord(q, string(k), v) {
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

func validRecord(q Queue, key string, data []byte) bool {
	switch {
	case key == "state":
		var state *State
		if json.Unmarshal(data, &state) != nil || state == nil {
			return false
		}
		if d := state.Drain; d != nil && (d.Action != "drain" || !validEvent(q, *d)) {
			return false
		}
		for _, e := range state.Holds {
			if (e.Action != "hold" && e.Action != "cancel_hold") || !validEvent(q, e) {
				return false
			}
		}
		for _, e := range state.Pending {
			if !validEvent(q, e) || e.Action != "run_now" && (e.Run <= 0 || e.StagingSHA == "") {
				return false
			}
		}
		r := state.Release
		return r == nil || r.PR > 0 && r.SHA != "" && !r.At.IsZero()
	case strings.HasPrefix(key, "delivery:"):
		var e Event
		return json.Unmarshal(data, &e) == nil && key == deliveryKey(e) && validEvent(q, e)
	case strings.HasPrefix(key, "event:"):
		var e Event
		return json.Unmarshal(data, &e) == nil && key == receiptKey(e.Actor, e.ID) && validEvent(q, e)
	case strings.HasPrefix(key, "failures:"):
		num, sha, _ := strings.Cut(strings.TrimPrefix(key, "failures:"), ":")
		pr, err := strconv.Atoi(num)
		if err != nil || pr < 1 || sha == "" || len(data) == 0 || string(data) == "null" {
			return false
		}
		count, err := readCount(data)
		return err == nil && count.N >= 0 && (data[0] != '{' || !count.Last.IsZero())
	default:
		return key == "retention_cursor" && strings.HasPrefix(string(data), "event:")
	}
}

func validEvent(q Queue, e Event) bool {
	if e.Queue != q || e.Actor == "" || e.ID == "" || e.At.IsZero() {
		return false
	}
	switch e.Actor {
	case "system:cleanup":
		return e.Action == "cancel_auto" && e.Run > 0 && e.Stage != "" && e.StagingSHA != ""
	case "system:quarantine":
		return (e.Action == "failure" || e.Action == "hold") && e.Scope == "sha" && e.PR > 0 && e.SHA != ""
	case "system:run-now", "system:gate":
		if e.Action != "hold" || e.Scope != "batch" || e.ID != e.Batch {
			return false
		}
		e.ID = "run_now" // The generated staging branch can exceed the command ID limit.
	case "system:timer":
		if e.Action != "unhold" {
			return false
		}
		e.ID = "resume" // Generated IDs can exceed the manual command limit.
		if e.Scope == "pr" {
			e.SHA = ""
		}
	}
	return e.Valid() && (e.Scope != "batch" || e.Action == "unhold" || len(e.Members) > 0)
}
