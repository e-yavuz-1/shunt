package hold

import (
	"bytes"
	"encoding/json"
	"slices"
	"strings"
	"time"

	bolt "go.etcd.io/bbolt"
)

const pageSize = 32

// Read at most one page per poll, including receipts from earlier versions.
func records(b bucket, prefix, after string) ([]Event, error) {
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
			pg.key, []byte(max(after, prefix+":")), []byte(prefix+";"), pageSize)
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
	for k, v := c.Seek([]byte(max(after, prefix+":"))); bytes.HasPrefix(k, []byte(prefix+":")) && len(events) < pageSize; k, v = c.Next() {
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
		state, err := readState(b)
		if err != nil {
			return err
		}
		active := make(map[string]bool)
		if d := state.Drain; d != nil {
			active[receiptKey(d.Actor, d.ID)] = true
		}
		for _, h := range state.Holds {
			active[receiptKey(h.Actor, h.ID)] = true
		}
		for _, e := range state.Pending {
			active[receiptKey(e.Actor, e.ID)] = true
		}
		cursor := []byte("retention_cursor")
		page, err := records(b, "event", string(b.Get(cursor)))
		if err != nil {
			return err
		}
		var last string
		for _, e := range page {
			last = receiptKey(e.Actor, e.ID)
			if !active[last] && e.At.Before(cutoff) {
				if e.Action == "failure" {
					key := []byte(failureKey(e.PR, e.SHA))
					count, err := readCount(b.Get(key))
					if err != nil {
						return err
					}
					if !count.Last.IsZero() && count.Last.Before(cutoff) {
						if err := b.Delete(key); err != nil {
							return err
						}
					}
				}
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

func historyKey(e Event) string {
	return e.At.UTC().Format("20060102150405.000000000") + ":" + receiptKey(e.Actor, e.ID)
}

func (s *Store) History(q Queue, after string) (Page, error) {
	page := Page{Events: []Event{}}
	err := s.access(q, false, func(b bucket) error {
		// Older cursors finish in key order. Sort only on explicit history
		// requests, keeping at most two pages and no secondary write index.
		legacy := strings.HasPrefix(after, "event:")
		cursor := ""
		if legacy {
			cursor = after
		}
		for {
			events, err := records(b, "event", cursor)
			if err != nil {
				return err
			}
			if legacy {
				page.Events = events
				if len(events) == pageSize {
					last := events[len(events)-1]
					page.Next = receiptKey(last.Actor, last.ID)
				}
				return nil
			}
			for _, e := range events {
				if historyKey(e) > after {
					page.Events = append(page.Events, e)
				}
			}
			slices.SortFunc(page.Events, func(a, b Event) int {
				if cmp := a.At.Compare(b.At); cmp != 0 {
					return cmp
				}
				return strings.Compare(historyKey(a), historyKey(b))
			})
			if len(page.Events) >= pageSize {
				page.Events = page.Events[:pageSize]
				page.Next = historyKey(page.Events[pageSize-1])
			}
			if len(events) < pageSize {
				return nil
			}
			last := events[len(events)-1]
			cursor = receiptKey(last.Actor, last.ID)
		}
	})
	return page, err
}
