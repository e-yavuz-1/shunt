// Package hold stores queue policy decisions separately from merge evidence.
package hold

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	bolt "go.etcd.io/bbolt"
)

type Queue struct {
	Owner string `json:"owner"`
	Repo  string `json:"repo"`
	Base  string `json:"base"`
}

type Command struct {
	Window string    `json:"window,omitempty"`
	ID     string    `json:"id"`
	Action string    `json:"action"`
	Scope  string    `json:"scope"`
	PR     int       `json:"pr,omitempty"`
	SHA    string    `json:"sha,omitempty"`
	Stage  string    `json:"stage,omitempty"`
	Run    int64     `json:"run,omitempty"`
	Batch  string    `json:"batch,omitempty"`
	Reason string    `json:"reason"`
	Until  time.Time `json:"until,omitzero"`
	OnPush bool      `json:"on_push,omitempty"`
	Cancel bool      `json:"cancel,omitempty"`
	IfHold string    `json:"if_hold,omitempty"`
}

type Event struct {
	Queue
	Command
	Result  string         `json:"result,omitempty"`
	Actor   string         `json:"actor"`
	At      time.Time      `json:"at"`
	Members map[int]string `json:"members,omitempty"`

	StagingSHA string    `json:"staging_sha,omitempty"`
	CheckAfter time.Time `json:"check_after,omitzero"`
	Checks     int       `json:"checks,omitempty"`
}

type Decision struct{ Held, Cancel bool }

type State struct {
	Outage  *Outage        `json:"outage,omitempty"`
	Drain   *Event         `json:"drain,omitempty"`
	Holds   []Event        `json:"holds"`
	Release *Release       `json:"release,omitempty"`
	Pending []Event        `json:"pending,omitempty"`
	Manual  map[int]string `json:"manual,omitempty"`
}

func (s State) Match(pr int, sha string) Decision {
	var d Decision
	for _, h := range s.Holds {
		if h.Scope == "queue" || h.Scope == "batch" && sha != "" && h.Members[pr] == sha ||
			h.PR == pr && pr > 0 && (h.Scope == "pr" || h.SHA == sha) {
			d.Held = true
			d.Cancel = d.Cancel || h.Cancel
		}
	}
	return d
}

var (
	ErrInvalid  = errors.New("invalid_command")
	ErrConflict = errors.New("command_conflict")
	ErrBatch    = errors.New("unknown_batch")
	fullSHA     = regexp.MustCompile("^[0-9a-f]{40}([0-9a-f]{24})?$")
)

func (c Command) Valid() bool {
	if c.Action == "resolve_cancel" {
		if c.Run <= 0 || c.IfHold == "" || c.Scope != "queue" {
			return false
		}
		c.Action, c.Run, c.IfHold = "unhold", 0, ""
	}
	if c.Action == "drain" || c.Action == "resume" || c.Action == "reset_budget" {
		if c.Scope != "queue" || c.Cancel || !c.Until.IsZero() || (c.Action != "drain") != (c.IfHold != "") {
			return false
		}
		c.Action, c.IfHold = "hold", ""
	}
	if c.Action == "run_now" {
		if c.Scope != "queue" || c.Window == "" || len(c.Window) > 128 || c.Cancel || !c.Until.IsZero() || c.IfHold != "" {
			return false
		}
		c.Action = "hold"
	} else if c.Window != "" {
		return false
	}
	if c.IfHold != "" && c.Action != "unhold" {
		return false
	}
	if c.Action == "cancel" || c.Action == "cancel_hold" {
		if c.Scope != "sha" || c.Run <= 0 || c.Stage == "" || len(c.Stage) > 512 || c.Cancel ||
			(c.Action == "cancel" && (c.OnPush || !c.Until.IsZero())) {
			return false
		}
		c.Action = "hold"
	} else if c.Run != 0 || c.Stage != "" {
		return false
	}
	if c.ID == "" || len(c.ID) > 200 || strings.TrimSpace(c.Reason) == "" || len(c.Reason) > 1024 ||
		(c.Action != "hold" && c.Action != "unhold") || len(c.Batch) > 512 {
		return false
	}
	if c.Action == "unhold" && (c.Cancel || c.OnPush || !c.Until.IsZero()) {
		return false
	}
	switch c.Scope {
	case "queue", "batch":
		return c.PR == 0 && c.SHA == "" && !c.OnPush && (c.Scope == "batch") == (c.Batch != "")
	case "pr":
		return c.PR > 0 && c.Batch == "" && ((!c.OnPush && c.SHA == "") || (c.OnPush && fullSHA.MatchString(c.SHA)))
	case "sha":
		return c.PR > 0 && c.Batch == "" && fullSHA.MatchString(c.SHA)
	}
	return false
}

type Batch struct {
	SHA     string         `json:"staging_sha"`
	Members map[int]string `json:"members"`
}

type Release struct {
	PR         int
	SHA        string
	StagingSHA string `json:"StagingSHA,omitempty"`
	At         time.Time
}

type Store struct {
	*backend
	ctx context.Context
}

// WithContext scopes database work without copying locks or changing other callers.
func (s *Store) WithContext(ctx context.Context) *Store {
	return &Store{backend: s.backend, ctx: ctx}
}

type backend struct {
	db        *bolt.DB
	pg        *sql.DB
	holder    string
	threshold int
	mu        sync.RWMutex
	batches   map[Queue]map[string]Batch
	windows   map[Queue]Window
	changes   map[Queue]uint64
	starting  map[Queue]int
	reports   map[Queue]*Report
	Allowed   func(context.Context, Queue, string) bool
	// Notify runs after commit. Configure it once before serving requests.
	Notify   func(Event)
	Replay   func(Queue)
	Dispatch func(context.Context, Queue, func()) error

	RunNowFailure  string
	MaxTests       int
	RetryBudget    int
	InfraThreshold int
	Cooldown       time.Duration
	ResetOnSuccess bool
	Retention      time.Duration
}

func newStore(b *backend) *Store {
	b.reports = make(map[Queue]*Report)
	b.windows = make(map[Queue]Window)
	b.changes = make(map[Queue]uint64)
	b.starting = make(map[Queue]int)
	b.batches = make(map[Queue]map[string]Batch)
	return &Store{backend: b, ctx: context.Background()}
}

func Open(path string, threshold int) (*Store, error) {
	if threshold < 0 {
		return nil, ErrInvalid
	}
	db, err := bolt.Open(path, 0600, &bolt.Options{Timeout: time.Second})
	if err != nil {
		return nil, err
	}
	return newStore(&backend{db: db, threshold: threshold}), nil
}

func (s *Store) Close() error {
	if s.db != nil {
		return s.db.Close()
	}
	return nil
}

// Window binds a one-shot request to a leader and its last admitted heads.
type Window struct {
	ID      string         `json:"id"`
	Members map[int]string `json:"members"`
}

// Changes lets a long admission scan notice committed controls without
// reading storage for every PR. Only the owning replica accepts commands.
func (s *Store) Changes(q Queue) uint64 {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.changes[q]
}

func (s *Store) Window(q Queue) Window {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.windows[q]
}

func (s *Store) SetWindow(q Queue, members map[int]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.setWindow(q, members)
}

// PublishWindow rejects stale scans without invalidating an accepted request.
func (s *Store) PublishWindow(q Queue, members map[int]string, version uint64) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.starting[q] != 0 || s.changes[q] != version {
		return false
	}
	s.setWindow(q, members)
	return true
}

func (s *Store) setWindow(q Queue, members map[int]string) {
	if len(members) == 0 {
		delete(s.windows, q)
	} else if !maps.Equal(s.windows[q].Members, members) {
		s.windows[q] = Window{ID: rand.Text(), Members: members}
	}
}

// Report reads live evidence against an immutable engine snapshot.
type Report func(context.Context, bool) (any, error)

func (s *Store) Report(q Queue) Report {
	s.mu.RLock()
	defer s.mu.RUnlock()
	// A new snapshot keeps the slot. Retirement removes it, even if a
	// replacement queue publishes under the same key during a forge read.
	slot := s.reports[q]
	if slot == nil || *slot == nil {
		return nil
	}
	read := *slot
	return func(ctx context.Context, dry bool) (any, error) {
		value, err := read(ctx, dry)
		if err == nil && s.Shared() {
			_, err = s.WithContext(ctx).ReadOwned(q)
		}
		if err != nil {
			return nil, err
		}
		s.mu.RLock()
		defer s.mu.RUnlock()
		if s.reports[q] != slot {
			return nil, errors.New("queue retired during report")
		}
		return value, nil
	}
}

func (s *Store) SetReport(q Queue, report Report) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.reports[q] == nil {
		s.reports[q] = new(Report)
	}
	*s.reports[q] = report
}

// Publish replaces an immutable snapshot of currently addressable batches.
func (s *Store) Publish(q Queue, batches map[string]Batch) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.batches[q] = batches
	if batches == nil {
		delete(s.reports, q)
	}
	if batches == nil || len(batches) > 0 {
		delete(s.windows, q)
	}
}

// Retire withdraws a branch before cleanup can block on the forge.
func (s *Store) Retire(q Queue, branch string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if batches := s.batches[q]; batches[branch].Members != nil {
		next := maps.Clone(batches)
		delete(next, branch)
		s.batches[q] = next
	}
}

func (s *Store) Unpublish(q Queue) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.batches, q)
	delete(s.reports, q)
	delete(s.changes, q)
	delete(s.windows, q)
}

func (s *Store) Batches(q Queue) (map[string]Batch, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	b, ok := s.batches[q]
	return b, ok
}

func (q Queue) key() []byte {
	key, _ := json.Marshal(q)
	return key
}

func (s *Store) Read(q Queue) (State, error) {
	return s.read(q, "")
}

// ReadOwned checks the lease in the same query as the decision snapshot.
func (s *Store) ReadOwned(q Queue) (State, error) {
	return s.read(q, s.holder)
}

func (s *Store) read(q Queue, holder string) (State, error) {
	state := State{Holds: []Event{}}
	if s.pg != nil {
		err := s.readPostgres(q, holder, &state)
		return state, err
	}
	err := s.access(q, false, func(b bucket) error {
		var err error
		state, err = readState(b)
		return err
	})
	return state, err
}

func put(b bucket, key string, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return b.Put([]byte(key), data)
}

func (s *Store) Apply(q Queue, actor string, c Command) (Event, error) {
	return s.ApplySelected(q, actor, c, "")
}

func (s *Store) ResolveCancel(q Queue, actor string, c Command, checked Event) (Event, error) {
	if !c.Valid() || c.Action != "resolve_cancel" || actor == "" || strings.HasPrefix(actor, "system:") {
		return Event{}, ErrInvalid
	}
	return s.apply(Event{Queue: q, Command: c, Actor: actor, At: time.Now().UTC()}, &checked, "")
}

func (s *Store) ApplySelected(q Queue, actor string, c Command, stagingSHA string) (Event, error) {
	c.Until = c.Until.UTC()
	if !c.Valid() || actor == "" || strings.HasPrefix(actor, "system:") {
		return Event{}, ErrInvalid
	}
	return s.apply(Event{Queue: q, Command: c, Actor: actor, At: time.Now().UTC()}, nil, stagingSHA)
}

func receiptKey(actor, id string) string {
	return fmt.Sprintf("event:%d:%s:%s", len(actor), actor, id)
}

func (s *Store) Receipt(q Queue, actor string, c Command) (Event, error) {
	e, err := s.Lookup(q, actor, c.ID)
	c.Until = c.Until.UTC()
	if e.ID != "" && e.Command != c {
		return Event{}, ErrConflict
	}
	return e, err
}

func (s *Store) Lookup(q Queue, actor, id string) (Event, error) {
	var e Event
	err := s.access(q, false, func(b bucket) error {
		if data := b.Get([]byte(receiptKey(actor, id))); data != nil {
			return json.Unmarshal(data, &e)
		}
		return nil
	})
	return e, err
}

// Finish records the result separately from the hold, which remains in
// effect even if the forge response was lost.
func (s *Store) Finish(e Event) error {
	err := s.access(e.Queue, true, func(b bucket) error {
		key := receiptKey(e.Actor, e.ID)
		var saved Event
		if json.Unmarshal(b.Get([]byte(key)), &saved) != nil || (saved.Run == 0 && saved.Action != "run_now") || saved.Command != e.Command || !saved.At.Equal(e.At) {
			return ErrConflict
		}
		if saved.Result == "resolved" || saved.Result == "completed" || saved.Result == "cancelled" || saved.Checks != e.Checks ||
			saved.Action == "run_now" && saved.Result != "" {
			return ErrConflict
		}
		saved.Result = e.Result
		if e.Action == "run_now" {
			saved.Members = e.Members
		}
		if e.Run != 0 || e.Action == "run_now" {
			state, err := readState(b)
			if err != nil {
				return err
			}
			for i, pending := range state.Pending {
				if pending.Actor == e.Actor && pending.ID == e.ID {
					if e.Action == "run_now" && e.Result == "linger_ended" {
						if state.Drain != nil || state.Match(0, "").Held {
							return ErrConflict
						}
						// Pin the window across capacity waits regardless of failure policy.
						state.Manual = e.Members
					}
					if e.Run == 0 || e.Result == "cancelled" || e.Result == "completed" {
						state.Pending = append(state.Pending[:i], state.Pending[i+1:]...)
					} else {
						saved.Checks++
						saved.CheckAfter = time.Now().UTC().Add(30 * time.Second << min(saved.Checks-1, 4))
						state.Pending[i] = saved
					}
					for j, h := range state.Holds {
						if h.Actor == e.Actor && h.ID == e.ID {
							state.Holds[j] = saved
						}
					}
					if err := put(b, "state", state); err != nil {
						return err
					}
					break
				}
			}
		}
		e = saved
		return s.saveEvent(b, key, saved)
	})
	if err == nil && s.Notify != nil {
		s.Notify(e)
	}
	return err
}

// Persist the handoff before sending success. A replacement owner must
// reconcile an interrupted handoff with the forge before allowing holds.
func (s *Store) BeginRelease(q Queue, pr int, sha, stage string) (func() error, error) {
	r := Release{pr, sha, stage, time.Now().UTC()}
	var finish func() error
	err := s.access(q, true, func(b bucket) error {
		state, err := readState(b)
		if err != nil || state.Match(pr, sha).Held {
			return err
		}
		if state.Release != nil {
			return ErrConflict
		}
		state.Release = &r
		finish = func() error { return s.EndRelease(q, r) }
		return put(b, "state", state)
	})
	if err != nil {
		return nil, err
	}
	return finish, nil
}

func (s *Store) EndRelease(q Queue, r Release) error {
	return s.access(q, true, func(b bucket) error {
		state, err := readState(b)
		if err != nil || state.Release == nil || *state.Release != r {
			return err
		}
		state.Release = nil
		return put(b, "state", state)
	})
}

func readState(b bucket) (state State, err error) {
	state.Holds = []Event{}
	if data := b.Get([]byte("state")); data != nil {
		err = json.Unmarshal(data, &state)
	}
	return state, err
}

// Comment IDs are ordered by creation, even when delivery is delayed.
func (c Command) canRelease(h Event) bool {
	if c.IfHold != "" {
		return c.IfHold == h.Actor+"/"+h.ID
	}
	id, comment := strings.CutPrefix(c.ID, "comment:")
	if !comment {
		return true
	}
	old, ok := strings.CutPrefix(h.ID, "comment:")
	a, err := strconv.ParseUint(id, 10, 64)
	b, oldErr := strconv.ParseUint(old, 10, 64)
	return ok && err == nil && oldErr == nil && a > b
}

// HoldRunNow records the exact failed heads even before a branch was pushed.
func (s *Store) HoldRunNow(q Queue, batch string, members map[int]string, reason string) (Event, error) {
	return s.holdBatch(q, batch, members, reason, "system:run-now")
}

// HoldGate pauses the exact heads after inconclusive staging attempts.
func (s *Store) HoldGate(q Queue, batch string, members map[int]string, reason string) (Event, error) {
	return s.holdBatch(q, batch, members, reason, "system:gate")
}

func (s *Store) holdBatch(q Queue, batch string, members map[int]string, reason, actor string) (Event, error) {
	return s.apply(Event{
		Queue: q, Actor: actor, At: time.Now().UTC(), Members: members,
		Command: Command{ID: batch, Action: "hold", Scope: "batch", Batch: batch, Reason: reason},
	}, nil, "")
}

// NarrowRunNow pins a reduced retry before retiring its checkpoint.
// A nil set completes the window. Never admit a new or replacement head.
func (s *Store) NarrowRunNow(q Queue, members map[int]string) error {
	return s.access(q, true, func(b bucket) error {
		state, err := readState(b)
		if err != nil {
			return err
		}
		for n, sha := range members {
			if sha == "" || state.Manual[n] != sha {
				return ErrConflict
			}
		}
		state.Manual = members
		return put(b, "state", state)
	})
}

// Pin the window from validation through commit without holding a lock
// across storage calls. A concurrent scan cannot replace it in that gap.
func (s *Store) reserveWindow(q Queue) Window {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.starting[q]++
	return s.windows[q]
}

func (s *Store) finishControl(q Queue, reserved, changed bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if reserved {
		s.starting[q]--
		if s.starting[q] == 0 {
			delete(s.starting, q)
		}
	}
	if changed {
		s.changes[q]++
	}
}

func (s *Store) apply(e Event, previous *Event, stagingSHA string) (Event, error) {
	var changed, reserved bool
	err := s.access(e.Queue, true, func(b bucket) error {
		key := receiptKey(e.Actor, e.ID)
		if data := b.Get([]byte(key)); data != nil {
			var old Event
			if err := json.Unmarshal(data, &old); err != nil {
				return err
			}
			if old.Action == "failure" && e.Actor == "system:quarantine" {
				e.Action = "failure"
			}
			if old.Command != e.Command {
				return ErrConflict
			}
			e = old
			return nil
		}
		state, err := readState(b)
		if err != nil {
			return err
		}
		if e.Actor == "system:quarantine" {
			counter := failureKey(e.PR, e.SHA)
			count, err := readCount(b.Get([]byte(counter)))
			if err != nil {
				return err
			}
			count.Last = e.At
			count.N++
			if count.N < s.threshold {
				if err := put(b, counter, count); err != nil {
					return err
				}
				e.Action = "failure"
				return put(b, key, e)
			}
			if err := b.Delete([]byte(counter)); err != nil {
				return err
			}
		}
		if e.Action == "hold" || e.Action == "cancel_hold" {
			if !e.Until.IsZero() && !e.Until.After(e.At) {
				return ErrInvalid
			}
			if e.Scope == "batch" && e.Members == nil {
				batches, _ := s.Batches(e.Queue)
				e.Members = batches[e.Batch].Members
				if len(e.Members) == 0 {
					return ErrBatch
				}
			}
			if r := state.Release; r != nil && (State{Holds: []Event{e}}).Match(r.PR, r.SHA).Held {
				return ErrConflict
			}
		}
		if e.Action == "run_now" {
			reserved = true
			window := s.reserveWindow(e.Queue)
			if state.Drain != nil || window.ID != e.Window || state.Match(0, "").Held {
				return ErrConflict
			}
			for _, p := range state.Pending {
				if p.Action == "run_now" {
					return ErrConflict
				}
			}
			e.Members = window.Members
			state.Pending = append(state.Pending, e)
			changed = true
		}
		if e.Action == "resolve_cancel" {
			for i, p := range state.Pending {
				if p.Run != e.Run || p.Actor+"/"+p.ID != e.IfHold || p.Result != "unknown" || previous == nil ||
					p.Checks != previous.Checks || !p.At.Equal(previous.At) || p.StagingSHA != previous.StagingSHA || p.Stage != previous.Stage {
					continue
				}
				p.Result, e.Result = "resolved", "resolved"
				state.Pending = append(state.Pending[:i], state.Pending[i+1:]...)
				for j, h := range state.Holds {
					if h.Actor == p.Actor && h.ID == p.ID {
						state.Holds[j] = p
					}
				}
				if err := s.saveEvent(b, receiptKey(p.Actor, p.ID), p); err != nil {
					return err
				}
				changed = true
				break
			}
			if !changed {
				return ErrConflict
			}
		} else if e.Run != 0 {
			for _, p := range state.Pending {
				if p.Run == e.Run {
					return ErrConflict
				}
			}
			batches, _ := s.Batches(e.Queue)
			b := batches[e.Stage]
			if stagingSHA == "" || b.SHA != stagingSHA || b.Members[e.PR] != e.SHA {
				return ErrBatch
			}
			e.Members = b.Members
			e.StagingSHA = stagingSHA
			state.Pending = append(state.Pending, e)
			changed = true
		}
		switch e.Action {
		case "reset_budget":
			if state.Outage == nil || e.IfHold != state.Outage.ID {
				return ErrConflict
			}
			state.Outage = nil
			changed = true
		case "drain":
			if state.Drain != nil {
				return ErrConflict
			}
			state.Drain = &e
			changed = true
		case "resume":
			if state.Drain == nil || !e.canRelease(*state.Drain) {
				return ErrConflict
			}
			state.Drain = nil
			changed = true
		}
		if e.Action == "resolve_cancel" || e.Action == "cancel" || e.Action == "run_now" || e.Action == "drain" || e.Action == "resume" || e.Action == "reset_budget" {
			if err := put(b, "state", state); err != nil {
				return err
			}
			return s.saveEvent(b, key, e)
		}
		for i, h := range state.Holds {
			if h.Scope != e.Scope || h.Batch != e.Batch || h.PR != e.PR || (e.Scope == "sha" && h.SHA != e.SHA) {
				continue
			}
			if e.Action != "unhold" || !e.canRelease(h) {
				return ErrConflict
			}
			if previous != nil && (previous.ID != h.ID || previous.Actor != h.Actor) {
				return nil
			}
			state.Holds = append(state.Holds[:i], state.Holds[i+1:]...)
			changed = true
			break
		}
		if e.Action == "hold" || e.Action == "cancel_hold" {
			state.Holds = append(state.Holds, e)
			if e.Actor == "system:run-now" && maps.Equal(state.Manual, e.Members) {
				// Keep all heads pinned until the remaining split work finishes.
				state.Manual = nil
			}
			changed = true
		}
		if !changed && e.IfHold != "" {
			return ErrConflict
		}
		if changed {
			if err := put(b, "state", state); err != nil {
				return err
			}
		}
		return s.saveEvent(b, key, e)
	})
	s.finishControl(e.Queue, reserved, changed && err == nil)
	if err != nil {
		return Event{}, err
	}
	if changed && s.Notify != nil {
		s.Notify(e)
	}
	return e, err
}

// Refresh expires holds only against a current forge head, never a staged copy.
func (s *Store) Refresh(q Queue, now time.Time, heads map[int]string) error {
	state, err := s.ReadOwned(q)
	if err != nil {
		return err
	}
	_, err = s.RefreshState(q, state, now, heads)
	return err
}

// RefreshState only evaluates decisions present before the forge lookup.
func (s *Store) RefreshState(q Queue, state State, now time.Time, heads map[int]string) (State, error) {
	if s.Replay != nil {
		s.Replay(q)
	}
	if s.Retention > 0 {
		if err := s.prune(q, now.Add(-s.Retention)); err != nil {
			return State{}, err
		}
	}
	changed := false
	for _, h := range state.Holds {
		reason := ""
		if !h.Until.IsZero() && !now.Before(h.Until) {
			reason = "expired"
		} else if head := heads[h.PR]; h.OnPush && head != "" && head != h.SHA {
			reason = "head_changed"
		}
		if reason != "" {
			c := Command{ID: fmt.Sprintf("resume:%d:%s:%s", len(h.Actor), h.Actor, h.ID), Action: "unhold", Scope: h.Scope, PR: h.PR, SHA: h.SHA, Batch: h.Batch, Reason: reason}
			if _, err := s.apply(Event{Queue: q, Command: c, Actor: "system:timer", At: now.UTC()}, &h, ""); err != nil {
				return State{}, err
			}
			changed = true
		}
	}
	if changed {
		return s.ReadOwned(q)
	}
	return state, nil
}

type failureCount struct {
	N    int
	Last time.Time
}

func readCount(data []byte) (c failureCount, err error) {
	if len(data) > 0 {
		if data[0] == '{' {
			err = json.Unmarshal(data, &c)
		} else {
			err = json.Unmarshal(data, &c.N) // Legacy integer.
		}
	}
	return c, err
}

func failureKey(pr int, sha string) string {
	return fmt.Sprintf("failures:%d:%s", pr, sha)
}

// Success only clears existing failure counts, never a hold or its receipt.
func (s *Store) Success(q Queue, pr int, sha string) error {
	if !s.ResetOnSuccess || s.threshold < 2 {
		return nil
	}
	return s.access(q, true, func(b bucket) error {
		return b.Delete([]byte(failureKey(pr, sha)))
	})
}

// Failure counts distinct failed singleton attempts on one exact head.
func (s *Store) Failure(q Queue, pr int, sha, id string) (bool, error) {
	if s.threshold == 0 {
		return false, nil
	}
	c := Command{ID: fmt.Sprintf("fail:%d:%s:%s", pr, sha, id), Action: "hold", Scope: "sha", PR: pr, SHA: sha, Reason: "failure_threshold", OnPush: true}
	e, err := s.apply(Event{Queue: q, Command: c, Actor: "system:quarantine", At: time.Now().UTC()}, nil, "")
	return e.Action == "hold", err
}

func deliveryKey(e Event) string {
	return "delivery:" + historyKey(e) + ":" + e.Result
}

func (s *Store) saveEvent(b bucket, key string, e Event) error {
	if s.Replay != nil {
		if err := put(b, deliveryKey(e), e); err != nil {
			return err
		}
	}
	return put(b, key, e)
}

// Deliver reads one page, keeping network calls outside storage transactions.
func (s *Store) Deliver(q Queue, send func(Event) bool) error {
	var events []Event
	if err := s.access(q, false, func(b bucket) error {
		var err error
		events, err = records(b, "delivery", "")
		return err
	}); err != nil {
		return err
	}
	for _, e := range events {
		if s.Shared() {
			if _, err := s.ReadOwned(q); err != nil {
				return err
			}
		}
		if !send(e) {
			return errors.New("event delivery failed")
		}
		if err := s.access(q, true, func(b bucket) error {
			return b.Delete([]byte(deliveryKey(e)))
		}); err != nil {
			return err
		}
	}
	return nil
}

// TrackCleanup fences replacement staging before the asynchronous cancel POST.
func (s *Store) TrackCleanup(q Queue, branch, sha string, id int64, members map[int]string) error {
	e := Event{Queue: q, Actor: "system:cleanup", At: time.Now().UTC(), Members: members, StagingSHA: sha,
		Command: Command{ID: fmt.Sprintf("cleanup-%d", id), Action: "cancel_auto", Stage: branch, Run: id, Reason: "retired staging attempt"}}
	return s.access(q, true, func(b bucket) error {
		key := receiptKey(e.Actor, e.ID)
		if b.Get([]byte(key)) != nil {
			return ErrConflict
		}
		state, err := readState(b)
		if err != nil {
			return err
		}
		for _, p := range state.Pending {
			if p.Run == id {
				return ErrConflict
			}
		}
		state.Pending = append(state.Pending, e)
		if err := put(b, "state", state); err != nil {
			return err
		}
		return s.saveEvent(b, key, e)
	})
}
