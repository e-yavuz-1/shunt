package hold

import (
	"bytes"
	"encoding/json"
	"time"

	bolt "go.etcd.io/bbolt"
)

const pageSize = 32

// Read at most one page per poll, including receipts from earlier versions.
func receipts(b bucket, after string) ([]Event, error) {
	var events []Event
	add := func(data []byte) error {
		var e Event
		if err := json.Unmarshal(data, &e); err != nil {
			return err
		}
		events = append(events, e)
		return nil
	}
	if pg, ok := b.(*pgBucket); ok {
		rows, err := pg.tx.QueryContext(pg.ctx, `SELECT value FROM shunt_holds
			WHERE queue=$1 AND name>$2 AND name<$3 ORDER BY name LIMIT $4`,
			pg.key, []byte(max(after, "event:")), []byte("event;"), pageSize)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var data []byte
			if err := rows.Scan(&data); err != nil {
				return nil, err
			}
			if err := add(data); err != nil {
				return nil, err
			}
		}
		return events, rows.Err()
	}
	c := b.(*bolt.Bucket).Cursor()
	for k, v := c.Seek([]byte(max(after, "event:"))); bytes.HasPrefix(k, []byte("event:")) && len(events) < pageSize; k, v = c.Next() {
		if string(k) != after {
			if err := add(v); err != nil {
				return nil, err
			}
		}
	}
	return events, nil
}

func (s *Store) prune(q Queue, cutoff time.Time) error {
	return s.access(q, true, func(b bucket) error {
		var state State
		if data := b.Get([]byte("state")); data != nil {
			if err := json.Unmarshal(data, &state); err != nil {
				return err
			}
		}
		active := make(map[string]bool)
		for _, h := range state.Holds {
			active[receiptKey(h.Actor, h.ID)] = true
		}
		for _, e := range state.Pending {
			active[receiptKey(e.Actor, e.ID)] = true
		}
		cursor := []byte("retention_cursor")
		page, err := receipts(b, string(b.Get(cursor)))
		if err != nil {
			return err
		}
		var last string
		for _, e := range page {
			last = receiptKey(e.Actor, e.ID)
			if !active[last] && e.At.Before(cutoff) {
				if err := b.Delete([]byte(last)); err != nil {
					return err
				}
			}
		}
		if len(page) < pageSize {
			return b.Delete(cursor)
		}
		return b.Put(cursor, []byte(last))
	})
}

type Page struct {
	Events []Event `json:"events"`
	Next   string  `json:"next,omitempty"`
}

func (s *Store) History(q Queue, after string) (Page, error) {
	page := Page{Events: []Event{}}
	err := s.access(q, false, func(b bucket) error {
		events, err := receipts(b, after)
		if err != nil {
			return err
		}
		page.Events = append(page.Events, events...)
		if len(events) == pageSize {
			last := events[len(events)-1]
			page.Next = receiptKey(last.Actor, last.ID)
		}
		return nil
	})
	return page, err
}
