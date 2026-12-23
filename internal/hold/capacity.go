package hold

import (
	"bytes"
	"encoding/json"
	"slices"
	"time"

	bolt "go.etcd.io/bbolt"
)

// Reservation identifies a staging slot, including when it was granted.
type Reservation struct {
	Queue
	Branch    string
	At        time.Time
	Preparing bool `json:",omitempty"`
}

type retryHistory map[string][]time.Time

func (h retryHistory) expire(now time.Time) {
	for key, times := range h {
		times = slices.DeleteFunc(times, func(t time.Time) bool { return now.Sub(t) >= time.Hour })
		if len(times) == 0 {
			delete(h, key)
		} else {
			h[key] = times
		}
	}
}

type capacity struct {
	Limit   int
	Retries retryHistory // Inline history from earlier snapshots.
	Active  []Reservation
	Waiting []Reservation
}

// ActiveReservations discovers slots even after their engines have been removed.
// It is only a snapshot. ReleaseRetired checks ownership and the reservation again.
func (s *Store) ActiveReservations() ([]Reservation, error) {
	var c capacity
	key, name := []byte("staging-capacity"), []byte("slots")
	if s.pg != nil {
		var data []byte
		if err := s.pg.QueryRowContext(s.ctx, "SELECT (SELECT value FROM shunt_holds WHERE queue=$1 AND name=$2)", key, name).Scan(&data); err != nil || data == nil {
			return nil, err
		}
		if err := json.Unmarshal(data, &c); err != nil {
			return nil, err
		}
	} else if err := s.db.View(func(tx *bolt.Tx) error {
		if row := tx.Bucket(key); row != nil {
			if data := row.Get(name); data != nil {
				return json.Unmarshal(data, &c)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return c.Active, nil
}

// interrupted runs inside the owning queue transaction. Slot changes for
// this queue take the same lease lock.
func interrupted(local bucket, q Queue, branch string) bool {
	key := []byte("staging-capacity")
	var data []byte
	switch b := local.(type) {
	case *bolt.Bucket:
		if row := b.Tx().Bucket(key); row != nil {
			data = row.Get([]byte("slots"))
		}
	case *pgBucket:
		b.key = key
		data = b.Get([]byte("slots"))
		b.key = q.key()
	}
	var c capacity
	return json.Unmarshal(data, &c) == nil && slices.ContainsFunc(c.Active, func(slot Reservation) bool {
		return slot.Queue == q && slot.Branch == branch && !slot.Preparing && time.Since(slot.At) >= 30*time.Second
	})
}

// ReleaseRetired removes only the verified generation of a retired queue's slot.
func (s *Store) ReleaseRetired(slot Reservation) error {
	_, err := s.capacity(slot.Queue, "", "", nil, time.Time{}, nil, &slot, "")
	return err
}

// Reservations returns the current owner's slots before checkpoint recovery.
func (s *Store) Reservations(q Queue) (map[string]time.Time, error) {
	slots := make(map[string]time.Time)
	_, err := s.capacity(q, "", "", nil, time.Time{}, slots, nil, "")
	return slots, err
}

// RecoverReservations drops only builds which never crossed BeginPush.
// Retire the corresponding probe in the same lease-checked transaction.
func (s *Store) RecoverReservations(q Queue) (map[string]time.Time, error) {
	slots := make(map[string]time.Time)
	_, err := s.capacity(q, "", "", nil, time.Time{}, slots, nil, "recover")
	return slots, err
}

// Share a short transaction across all queues using the same operator store.
// The caller's queue lease is locked by access before touching the global row.
func (s *Store) Capacity(q Queue, branch, fingerprint string, live map[string]bool, now time.Time) (bool, error) {
	return s.capacity(q, branch, fingerprint, live, now, nil, nil, "")
}

// Reserve keeps an interrupted local build distinct from a possible push.
func (s *Store) Reserve(q Queue, branch, fingerprint string, live map[string]bool, now time.Time) (bool, error) {
	return s.capacity(q, branch, fingerprint, live, now, nil, nil, "prepare")
}

func (s *Store) BeginPush(q Queue, branch string) error {
	_, err := s.capacity(q, branch, "", nil, time.Time{}, nil, nil, "push")
	return err
}

func (s *Store) capacity(q Queue, branch, fingerprint string, live map[string]bool, now time.Time, slots map[string]time.Time, retired *Reservation, phase string) (bool, error) {
	if s.MaxTests == 0 && (live == nil || branch != "") {
		return true, nil
	}
	granted := false
	err := s.access(q, true, func(local bucket) error {
		state, err := readState(local)
		if err != nil {
			return err
		}
		for _, p := range state.Pending {
			if retired != nil && p.Run != 0 && p.Stage == retired.Branch {
				return nil
			}
			if live != nil && p.Run != 0 {
				live[p.Stage] = true
			}
		}
		if live != nil && len(state.Resolved) > 0 {
			before := len(state.Resolved)
			for name := range state.Resolved {
				// A probe can outlive its slot until the cooldown expires.
				if !live[name] && (state.Outage == nil || state.Outage.Probe != name) {
					delete(state.Resolved, name)
				}
			}
			if len(state.Resolved) != before {
				if err := put(local, "state", state); err != nil {
					return err
				}
			}
		}
		if s.MaxTests == 0 {
			return nil
		}
		var global bucket
		key := []byte("staging-capacity")
		switch b := local.(type) {
		case *bolt.Bucket:
			row, err := b.Tx().CreateBucketIfNotExists(key)
			if err != nil {
				return err
			}
			global = row
		case *pgBucket:
			if _, err := b.tx.ExecContext(b.ctx, "SELECT pg_advisory_xact_lock(hashtext('shunt.staging.capacity'))"); err != nil {
				return err
			}
			b.key = key
			global = b
		default:
			return ErrInvalid
		}
		var c capacity
		raw := global.Get([]byte("slots"))
		if raw != nil {
			if err := json.Unmarshal(raw, &c); err != nil {
				return err
			}
		}
		if phase == "push" {
			for i, slot := range c.Active {
				if slot.Queue == q && slot.Branch == branch && slot.Preparing {
					c.Active[i].Preparing = false
					return put(global, "slots", c)
				}
			}
			return ErrConflict
		}
		// A retired queue can return after discovery has reclaimed its
		// slot. Only a pre-push probe is known never to have run.
		probeCleared := false
		saveRemoved := func() error {
			if err := put(global, "slots", c); err != nil || !probeCleared {
				return err
			}
			if b, ok := local.(*pgBucket); ok {
				b.key = q.key()
			}
			return put(local, "state", state)
		}
		clearPreparingProbe := func(slot Reservation) {
			if o := state.Outage; slot.Preparing && o != nil && o.Probe == slot.Branch {
				o.Probe = ""
				probeCleared = true
			}
		}
		if retired != nil {
			i := slices.Index(c.Active, *retired)
			if i < 0 {
				return nil
			}
			clearPreparingProbe(c.Active[i])
			c.Active = slices.Delete(c.Active, i, i+1)
			return saveRemoved()
		}
		if slots != nil {
			if phase == "recover" {
				before := len(c.Active)
				c.Active = slices.DeleteFunc(c.Active, func(slot Reservation) bool {
					if slot.Queue != q || !slot.Preparing {
						return false
					}
					clearPreparingProbe(slot)
					return true
				})
				if len(c.Active) != before {
					if err := saveRemoved(); err != nil {
						return err
					}
				}
			}
			for _, slot := range c.Active {
				if slot.Queue == q {
					slots[slot.Branch] = slot.At
				}
			}
			return nil
		}
		c.Active = slices.DeleteFunc(c.Active, func(slot Reservation) bool {
			return slot.Queue == q && !live[slot.Branch]
		})
		for name := range live {
			if !slices.ContainsFunc(c.Active, func(slot Reservation) bool { return slot.Queue == q && slot.Branch == name }) {
				c.Active = append(c.Active, Reservation{q, name, now, false})
			}
		}
		// Let old reservations drain before admitting work with a different limit.
		if c.Limit != 0 && c.Limit != s.MaxTests && len(c.Active) > 0 {
			branch = ""
		} else {
			c.Limit = s.MaxTests
		}
		c.Waiting = slices.DeleteFunc(c.Waiting, func(slot Reservation) bool {
			return now.Sub(slot.At)/2 > max(time.Minute, s.PollInterval)
		})
		var history retryHistory
		var shard string
		if branch != "" && s.RetryBudget > 0 {
			// Use one byte of the hex digest. Releases never read retry history.
			shard = "retry:" + fingerprint[:min(2, len(fingerprint))]
			history = make(retryHistory)
			if data := global.Get([]byte(shard)); data != nil {
				if json.Unmarshal(data, &history) != nil || history == nil {
					return ErrInvalid
				}
			}
			history.expire(now)
			c.Retries.expire(now)
			if len(c.Retries[fingerprint])+len(history[fingerprint]) > s.RetryBudget {
				c.Waiting = slices.DeleteFunc(c.Waiting, func(slot Reservation) bool { return slot.Queue == q })
				branch = ""
			}
		}
		if branch != "" {
			i := slices.IndexFunc(c.Waiting, func(slot Reservation) bool { return slot.Queue == q })
			if i < 0 {
				c.Waiting = append(c.Waiting, Reservation{q, "", now, false})
			} else if now.Sub(c.Waiting[i].At) >= time.Minute {
				// Renew in place without writing the shared row on every poll.
				c.Waiting[i].At = now
			}
			if len(c.Active) < c.Limit && c.Waiting[0].Queue == q {
				c.Waiting = c.Waiting[1:]
				c.Active = append(c.Active, Reservation{q, branch, now, phase == "prepare"})
				if s.RetryBudget > 0 {
					history[fingerprint] = append(history[fingerprint], now)
					if err := put(global, shard, history); err != nil {
						return err
					}
				}
				granted = true
			}
		}
		data, err := json.Marshal(c)
		if err != nil || bytes.Equal(data, raw) {
			return err
		}
		return global.Put([]byte("slots"), data)
	})
	return granted, err
}
