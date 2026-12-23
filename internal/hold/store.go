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
	"slices"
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
	Sequence   uint64    `json:"sequence,omitempty"`
}

type Decision struct{ Held, Cancel bool }

// AdmittedHead pins a local drain to the selection made before staging.
type AdmittedHead struct {
	PR  int
	SHA string
}

type State struct {
	Resolved map[string]string `json:"resolved_stages,omitempty"`

	Manual   map[int]string   `json:"manual,omitempty"`
	Admitted [][]AdmittedHead `json:"admitted,omitempty"`

	Outage  *Outage  `json:"outage,omitempty"`
	Drain   *Event   `json:"drain,omitempty"`
	Holds   []Event  `json:"holds"`
	Release *Release `json:"release,omitempty"`
	Pending []Event  `json:"pending,omitempty"`
}

func (s *State) confirm(branch, sha string) {
	if s.Resolved == nil {
		s.Resolved = make(map[string]string)
	}
	s.Resolved[branch] = sha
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
	if c.ID == "" || len(c.ID) > 200 || strings.TrimSpace(c.Reason) == "" || len(c.Reason) > 1024 ||
		len(c.Batch) > 512 || len(c.Stage) > 512 || len(c.Window) > 128 || (c.Action == "run_now") != (c.Window != "") {
		return false
	}
	plain := !c.Cancel && !c.OnPush && c.Until.IsZero()
	queue := c.Scope == "queue" && c.PR == 0 && c.SHA == "" && c.Batch == "" && c.Stage == "" && plain
	switch c.Action {
	case "run_now", "drain":
		return queue && c.Run == 0 && c.IfHold == ""
	case "resume", "reset_budget":
		return queue && c.Run == 0 && c.IfHold != ""
	case "resolve_stage":
		return plain && c.Scope == "queue" && c.Stage != "" && c.Run == 0 && c.IfHold == "" &&
			c.PR == 0 && c.SHA == "" && c.Batch == ""
	case "resolve_cancel":
		return queue && c.Run > 0 && c.IfHold != ""
	case "cancel", "cancel_hold":
		return c.Scope == "sha" && c.PR > 0 && fullSHA.MatchString(c.SHA) && c.Batch == "" &&
			c.Run > 0 && c.Stage != "" && c.IfHold == "" && !c.Cancel && (c.Action == "cancel_hold" || plain)
	case "hold":
		if c.Run != 0 || c.Stage != "" || c.IfHold != "" {
			return false
		}
	case "unhold":
		if c.Run != 0 || c.Stage != "" || !plain {
			return false
		}
	default:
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
	PR  int
	SHA string
	At  time.Time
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
	reports   map[Queue]Report
	Allowed   func(context.Context, Queue, string) bool
	// Notify runs after commit. Configure it once before serving requests.
	Notify   func(Event)
	Replay   func(Queue)
	Dispatch func(context.Context, Queue, func()) error

	PollInterval   time.Duration
	MaxTests       int
	RetryBudget    int
	InfraThreshold int
	Cooldown       time.Duration
	ResetOnSuccess bool
	BisectRunNow   bool
	Retention      time.Duration
}

func newStore(b *backend) *Store {
	b.reports = make(map[Queue]Report)
	b.windows = make(map[Queue]Window)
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

func (s *Store) Window(q Queue) Window {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.windows[q]
}

func (s *Store) SetWindow(q Queue, members map[int]string) {
	s.mu.Lock()
	defer s.mu.Unlock()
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
	return s.reports[q]
}

func (s *Store) SetReport(q Queue, report Report) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reports[q] = report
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

// SaveAdmitted updates only the local recovery data, keeping concurrent
// operator decisions intact.
func (s *Store) SaveAdmitted(q Queue, groups [][]AdmittedHead) error {
	return s.access(q, true, func(b bucket) error {
		state, err := readState(b)
		if err != nil {
			return err
		}
		state.Admitted = groups
		if len(groups) == 0 {
			state.Manual = nil
		}
		return put(b, "state", state)
	})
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

// Keep the visible hold in sync with the decision that requested cancellation.
func (state *State) recordResult(i int, e *Event, done bool) {
	if state.Pending[i].Result != e.Result {
		e.Sequence++
	}
	if done {
		state.Pending = append(state.Pending[:i], state.Pending[i+1:]...)
	} else {
		e.Checks++
		e.CheckAfter = time.Now().UTC().Add(30 * time.Second << min(e.Checks-1, 4))
		state.Pending[i] = *e
	}
	for j, h := range state.Holds {
		if h.Actor == e.Actor && h.ID == e.ID {
			state.Holds[j].Result = e.Result
		}
	}
}

// Finish records the result separately from the hold, which remains in
// effect even if the forge response was lost.
func (s *Store) Finish(e Event) error {
	_, err := s.FinishEvent(e)
	return err
}

// FinishEvent returns the exact receipt committed for idempotent replay.
func (s *Store) FinishEvent(e Event) (Event, error) {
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
		state, err := readState(b)
		if err != nil {
			return err
		}
		saved.Result = e.Result
		for i, p := range state.Pending {
			if p.Actor != e.Actor || p.ID != e.ID {
				continue
			}
			if saved.Action == "run_now" && saved.Result == "linger_ended" {
				state.Manual = e.Members
			}
			state.recordResult(i, &saved, e.Run == 0 || e.Result == "cancelled" || e.Result == "completed")
			e = saved
			return s.saveEvent(b, saved, &state)
		}
		return s.saveEvent(b, saved, nil)
	})
	if err == nil && s.Notify != nil {
		s.Notify(e)
	}
	return e, err
}

// Persist the handoff before sending success. A replacement owner must
// reconcile an interrupted handoff with the forge before allowing holds.
func (s *Store) BeginRelease(q Queue, pr int, sha string) (func() error, error) {
	r := Release{pr, sha, time.Now().UTC()}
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

func (s *Store) HoldRunNow(q Queue, batch string, members map[int]string) (Event, error) {
	return s.apply(Event{
		Queue: q, Actor: "system:run-now", At: time.Now().UTC(), Members: members,
		Command: Command{ID: batch, Action: "hold", Scope: "batch", Batch: batch, Reason: "Manual staging check failed"},
	}, nil, "")
}

func (s *Store) apply(e Event, previous *Event, stagingSHA string) (Event, error) {
	var resolved *Event
	changed := false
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
		adding := e.Action == "hold" || e.Action == "cancel_hold"
		if adding {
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
		switch e.Action {
		case "run_now":
			window := s.Window(e.Queue)
			if state.Drain != nil || window.ID != e.Window || state.Match(0, "").Held {
				return ErrConflict
			}
			if slices.ContainsFunc(state.Pending, func(p Event) bool { return p.Action == "run_now" }) {
				return ErrConflict
			}
			e.Members = window.Members
			state.Pending = append(state.Pending, e)
			changed = true
		case "resolve_stage":
			batches, _ := s.Batches(e.Queue)
			if stagingSHA != e.Stage || len(batches[e.Stage].Members) != 0 || state.Resolved[e.Stage] != "" ||
				slices.ContainsFunc(state.Pending, func(p Event) bool { return p.Stage == e.Stage }) {
				return ErrConflict
			}
			if s.MaxTests > 0 {
				if !interrupted(b, e.Queue, e.Stage) {
					return ErrConflict
				}
			} else if _, known := batches[e.Stage]; !known && (state.Outage == nil || state.Outage.Probe != e.Stage) {
				return ErrConflict
			}
			sha := batches[e.Stage].SHA
			if sha == "" {
				sha = "missing"
			}
			state.confirm(e.Stage, sha)
			e.Result, changed = "resolved", true
		case "resolve_cancel":
			for i, p := range state.Pending {
				if p.Run != e.Run || p.Actor+"/"+p.ID != e.IfHold || p.Result != "unknown" || previous == nil ||
					p.Checks != previous.Checks || !p.At.Equal(previous.At) || p.StagingSHA != previous.StagingSHA || p.Stage != previous.Stage {
					continue
				}
				state.confirm(p.Stage, p.StagingSHA)
				p.Result, e.Result = "resolved", "resolved"
				state.recordResult(i, &p, true)
				resolved = &p
				if err := s.saveEvent(b, p, nil); err != nil {
					return err
				}
				changed = true
				break
			}
			if !changed {
				return ErrConflict
			}
		case "cancel", "cancel_hold":
			if state.hasRun(e.Run) {
				return ErrConflict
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
		if adding || e.Action == "unhold" {
			for i, h := range state.Holds {
				if h.Scope != e.Scope || h.Batch != e.Batch || h.PR != e.PR || (e.Scope == "sha" && h.SHA != e.SHA) {
					continue
				}
				if adding || !e.canRelease(h) {
					return ErrConflict
				}
				if previous != nil && (previous.ID != h.ID || previous.Actor != h.Actor || !previous.At.Equal(h.At)) {
					return nil
				}
				state.Holds = append(state.Holds[:i], state.Holds[i+1:]...)
				changed = true
				break
			}
			if adding {
				state.Holds = append(state.Holds, e)
				changed = true
			}
			if !changed && e.IfHold != "" {
				return ErrConflict
			}
		}
		if changed {
			return s.saveEvent(b, e, &state)
		}
		return s.saveEvent(b, e, nil)
	})
	if err != nil {
		return Event{}, err
	}
	if changed && s.Notify != nil {
		if resolved != nil {
			s.Notify(*resolved)
		}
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
			c := Command{ID: "resume:" + historyKey(h), Action: "unhold", Scope: h.Scope, PR: h.PR, SHA: h.SHA, Batch: h.Batch, Reason: reason}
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
	key := "delivery:" + historyKey(e) + ":"
	if e.Sequence == 0 {
		return key + e.Result // Initial events and pre-sequence outboxes.
	}
	return fmt.Sprintf("%s~%020d", key, e.Sequence)
}

// Persist the decision, any state change and its delivery in one transaction.
func (s *Store) saveEvent(b bucket, e Event, state *State) error {
	if state != nil {
		if err := put(b, "state", state); err != nil {
			return err
		}
	}
	if s.Replay != nil {
		if err := put(b, deliveryKey(e), e); err != nil {
			return err
		}
	}
	return put(b, receiptKey(e.Actor, e.ID), e)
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

func (s State) hasRun(id int64) bool {
	return slices.ContainsFunc(s.Pending, func(e Event) bool { return e.Run == id })
}

// TrackCleanup fences replacement staging before the asynchronous cancel POST.
// Compare the hold snapshot used for selection inside the intent transaction.
func (s *Store) TrackCleanup(q Queue, branch, sha string, id int64, members map[int]string, expected ...Event) (Event, error) {
	e := Event{Queue: q, Actor: "system:cleanup", At: time.Now().UTC(), Members: members, StagingSHA: sha,
		Command: Command{ID: fmt.Sprintf("cleanup-%d", id), Action: "cancel_auto", Stage: branch, Run: id, Reason: "retired staging attempt"}}
	err := s.access(q, true, func(b bucket) error {
		key := receiptKey(e.Actor, e.ID)
		if b.Get([]byte(key)) != nil {
			return ErrConflict
		}
		state, err := readState(b)
		if err != nil {
			return err
		}
		if state.hasRun(id) {
			return ErrConflict
		}
		if len(expected) > 0 && !slices.EqualFunc(expected, state.Holds, func(a, b Event) bool {
			return a.Actor == b.Actor && a.ID == b.ID && a.At.Equal(b.At)
		}) {
			return ErrConflict
		}
		state.Pending = append(state.Pending, e)
		return s.saveEvent(b, e, &state)
	})
	if err != nil {
		return Event{}, err
	}
	if s.Notify != nil {
		s.Notify(e)
	}
	return e, nil
}
