package hold

import (
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestHoldLifecycle(t *testing.T) {
	path := filepath.Join(t.TempDir(), "holds.db")
	q := Queue{"org", "repo", "main"}
	s, err := Open(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	sha := strings.Repeat("a", 40)
	c := Command{ID: "one", Action: "hold", Scope: "sha", PR: 7, SHA: sha, Reason: "investigating"}
	first, err := s.Apply(q, "alice", c)
	if err != nil || first.Actor != "alice" || first.At.IsZero() {
		t.Fatalf("hold: %+v %v", first, err)
	}
	s.Close()
	s, err = Open(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if again, err := s.Apply(q, "alice", c); err != nil || !first.At.Equal(again.At) {
		t.Fatal("replay changed the original operation")
	}
	c.Reason = "different"
	if _, err := s.Apply(q, "alice", c); err == nil {
		t.Fatal("accepted conflicting request ID")
	}
	check := func(want bool) {
		t.Helper()
		state, err := s.Read(q)
		if err != nil || state.Match(7, sha).Held != want || state.Match(8, sha).Held {
			t.Fatalf("state: %+v %v", state, err)
		}
	}
	check(true)
	c.ID, c.Action = "two", "unhold"
	c.IfHold = "bob/one"
	if _, err := s.Apply(q, "alice", c); err != ErrConflict {
		t.Fatalf("stale unhold: %v", err)
	}
	c.IfHold = "alice/one"
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	check(false)
	c.IfHold = ""
	c.ID, c.Action, c.Until = "three", "hold", time.Now().Add(time.Hour)
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	if err := s.Refresh(q, c.Until, nil); err != nil {
		t.Fatal(err)
	}
	check(false)
	for i, id := range []string{"run1", "run1", "run2"} {
		held, err := s.Failure(q, 7, sha, id)
		if err != nil || held != (i == 2) {
			t.Fatalf("failure %s: %v %v", id, held, err)
		}
	}
	check(true)
	if err := s.Refresh(q, time.Now(), map[int]string{7: strings.Repeat("b", 40)}); err != nil {
		t.Fatal(err)
	}
	check(false)
}

func TestBatchAndQueue(t *testing.T) {
	q := Queue{"org", "repo", "main"}
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	c := Command{ID: "first", Action: "hold", Scope: "batch", Batch: "stage", Reason: "triage"}
	if _, err := s.Apply(q, "user", c); err == nil {
		t.Fatal("accepted unknown batch")
	}
	s.Publish(q, map[string]Batch{"stage": {Members: map[int]string{1: "head"}}})
	if _, err := s.Apply(q, "user", c); err != nil {
		t.Fatal(err)
	}
	s.Publish(q, nil)
	state, _ := s.Read(q)
	if !state.Match(1, "head").Held || state.Match(2, "head").Held || state.Match(1, "head").Cancel {
		t.Fatal("wrong batch scope or default cancellation")
	}
	if _, err := s.Apply(q, "user", Command{ID: "second", Action: "hold", Scope: "queue", Reason: "freeze"}); err != nil {
		t.Fatal(err)
	}
	state, _ = s.Read(q)
	if !state.Match(99, "other").Held {
		t.Fatal("queue hold missed another PR")
	}
}

func TestHoldDuringRelease(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	finish, err := s.BeginRelease(q, 1, "head")
	if err != nil || finish == nil {
		t.Fatalf("begin release: %v", err)
	}
	c := Command{ID: "pause", Action: "hold", Scope: "queue", Reason: "review"}
	if _, err := s.Apply(q, "user", c); err != ErrConflict {
		t.Fatalf("overlapping hold: %v", err)
	}
	other := Command{ID: "other", Action: "hold", Scope: "pr", PR: 2, Reason: "review"}
	if _, err := s.Apply(q, "user", other); err != nil {
		t.Fatal(err)
	}
	finish()
	if _, err := s.Apply(q, "user", c); err != nil {
		t.Fatal(err)
	}
}

func TestHoldConflict(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	c := Command{ID: "pause", Action: "hold", Scope: "sha", PR: 1, SHA: strings.Repeat("a", 40), Reason: "review"}
	if _, err := s.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	c.Action, c.Run, c.Stage, c.Until = "cancel_hold", 7, "stage", time.Now().Add(time.Hour)
	s.Publish(q, map[string]Batch{"stage": {SHA: "tip", Members: map[int]string{1: c.SHA}}})
	if _, err := s.ApplySelected(q, "bob", c, "old"); err != ErrBatch {
		t.Fatalf("accepted a stale selection: %v", err)
	}
	if _, err := s.ApplySelected(q, "bob", c, "tip"); err != ErrConflict {
		t.Fatalf("replaced an existing hold: %v", err)
	}
	state, err := s.Read(q)
	if err != nil || len(state.Holds) != 1 || state.Holds[0].Actor != "alice" || !state.Holds[0].Until.IsZero() {
		t.Fatalf("original hold changed: %+v %v", state, err)
	}
}

func TestHoldReceiptRetention(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	c := Command{ID: "active", Action: "hold", Scope: "pr", PR: 1, Reason: "review"}
	if _, err := s.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	c.ID, c.Action, c.PR = "finished", "unhold", 2
	if _, err := s.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(2 * time.Hour)
	for _, ttl := range []time.Duration{0, time.Hour} {
		s.Retention = ttl
		if err := s.Refresh(q, now, nil); err != nil {
			t.Fatal(err)
		}
		if e, err := s.Lookup(q, "operator", "active"); err != nil || e.ID == "" {
			t.Fatal("active decision lost")
		}
		if e, err := s.Lookup(q, "operator", "finished"); err != nil || (e.ID == "") != (ttl > 0) {
			t.Fatalf("retention %s: %v %v", ttl, e, err)
		}
	}
}

func TestHistoryPages(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	for n := range pageSize + 1 {
		c := Command{ID: strings.Repeat("x", pageSize+1-n), Action: "unhold", Scope: "queue", Reason: "resume"}
		if _, err := s.Apply(q, "user", c); err != nil {
			t.Fatal(err)
		}
	}
	first, err := s.History(q, "")
	if err != nil || len(first.Events) != pageSize || first.Next == "" || len(first.Events[0].ID) != pageSize+1 {
		t.Fatalf("first page: %v", err)
	}
	last, err := s.History(q, first.Next)
	if err != nil || len(last.Events) != 1 || last.Next != "" || len(last.Events[0].ID) != 1 {
		t.Fatalf("last page: %v %v", last, err)
	}
}

func TestFailureCounterRetention(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 3)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	s.Retention = time.Hour
	for _, pr := range []int{1, 2} {
		if _, err := s.Failure(q, pr, "head", "first"); err != nil {
			t.Fatal(err)
		}
	}
	cutoff := time.Now()
	if _, err := s.Failure(q, 2, "head", "second"); err != nil {
		t.Fatal(err)
	}
	if err := s.Refresh(q, cutoff.Add(s.Retention), nil); err != nil {
		t.Fatal(err)
	}
	if held, err := s.Failure(q, 2, "head", "third"); err != nil || !held {
		t.Fatalf("lost recent counter: %v %v", held, err)
	}
	for _, run := range []string{"second", "third"} {
		if held, err := s.Failure(q, 1, "head", run); err != nil || held {
			t.Fatalf("retained expired counter: %v %v", held, err)
		}
	}
}

func TestSharedCapacity(t *testing.T) {
	path := filepath.Join(t.TempDir(), "operators.db")
	open := func() *Store {
		s, err := Open(path, 0)
		if err != nil {
			t.Fatal(err)
		}
		s.MaxTests, s.RetryBudget = 1, 1
		return s
	}
	s := open()
	now := time.Now()
	a, b := Queue{"org", "a", "main"}, Queue{"org", "b", "main"}
	check := func(q Queue, branch string, want bool) {
		t.Helper()
		ok, err := s.Capacity(q, branch, q.Repo, map[string]bool{}, now)
		if err != nil || ok != want {
			t.Fatalf("%v %q: got %v, %v", q, branch, ok, err)
		}
	}
	check(a, "first", true)
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open()
	defer s.Close()
	check(b, "second", false)
	check(a, "third", false)
	check(b, "second", true)
	check(b, "", false)
	check(a, "third", true)
	check(a, "fourth", false)
	now = now.Add(time.Hour)
	check(a, "fourth", true)
}

func TestLongRunningProbe(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.InfraThreshold, s.Cooldown = 2, time.Minute
	q := Queue{"org", "repo", "main"}
	now := time.Now()
	for _, branch := range []string{"a", "b"} {
		if _, err := s.Budget(q, "signal", branch, "infrastructure_error", now); err != nil {
			t.Fatal(err)
		}
	}
	if ok, err := s.Budget(q, "signal", "first", "", now.Add(time.Minute)); !ok || err != nil {
		t.Fatalf("first probe: %v %v", ok, err)
	}
	if ok, err := s.Budget(q, "signal", "second", "", now.Add(3*time.Minute)); ok || err != nil {
		t.Fatalf("overlapping probe: %v %v", ok, err)
	}
	if _, err := s.Budget(q, "signal", "first", "success", now.Add(4*time.Minute)); err != nil {
		t.Fatal(err)
	}
	if state, err := s.Read(q); err != nil || state.Outage != nil {
		t.Fatalf("probe did not clear outage: %+v %v", state.Outage, err)
	}
}

func TestExpiryAfterReceiptReuse(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	s.Retention = time.Hour
	c := Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "review", Until: time.Now().UTC().Add(2 * time.Hour)}
	for range 2 {
		if _, err := s.Apply(q, "operator", c); err != nil {
			t.Fatal(err)
		}
		if err := s.Refresh(q, c.Until, nil); err != nil {
			t.Fatal(err)
		}
		if state, err := s.Read(q); err != nil || len(state.Holds) != 0 {
			t.Fatalf("expired hold: %+v %v", state.Holds, err)
		}
		if err := s.Refresh(q, c.Until, nil); err != nil {
			t.Fatal(err)
		}
		c.Until = c.Until.Add(time.Minute)
	}
}

func TestCleanupRejectsWithdrawnHold(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	h, err := s.Apply(q, "op", Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Cancel: true, Reason: "review"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Apply(q, "op", Command{ID: "resume", Action: "unhold", Scope: "pr", PR: 1, IfHold: "op/pause", Reason: "done"}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TrackCleanup(q, "stage", "sha", 1, map[int]string{1: "head"}, h); err != ErrConflict {
		t.Fatalf("stale cleanup: %v", err)
	}
	if state, err := s.Read(q); err != nil || len(state.Pending) != 0 {
		t.Fatal(state, err)
	}
}

func TestCleanupNotifications(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	var events []Event
	s.Notify = func(e Event) { events = append(events, e) }
	if _, err := s.TrackCleanup(q, "stage", "sha", 1, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.TrackCleanup(q, "stage", "sha", 1, nil); err != ErrConflict {
		t.Fatal("duplicate cleanup accepted")
	}
	if len(events) != 1 || events[0].Action != "cancel_auto" || events[0].Run != 1 || events[0].Result != "" {
		t.Errorf("cleanup intent: %+v", events)
	}
	state, err := s.Read(q)
	if err != nil || len(state.Pending) != 1 {
		t.Fatal(state, err)
	}
	p := state.Pending[0]
	p.Result = "unknown"
	if err := s.Finish(p); err != nil {
		t.Fatal(err)
	}
	p, err = s.Lookup(q, p.Actor, p.ID)
	if err != nil || p.Result != "unknown" {
		t.Fatal(p, err)
	}
	events = nil
	c := Command{Action: "resolve_cancel", Scope: "queue", ID: "confirm", Reason: "verified stopped", Run: p.Run, IfHold: p.Actor + "/" + p.ID}
	for range 2 {
		if _, err := s.ResolveCancel(q, "operator", c, p); err != nil {
			t.Fatal(err)
		}
	}
	if len(events) != 2 || events[0].ID != p.ID || events[0].Sequence != 2 || events[0].Result != "resolved" ||
		events[1].ID != c.ID || events[1].Result != "resolved" {
		t.Fatalf("resolution events: %+v", events)
	}
}

func TestCancellationReplayOrder(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.Replay = func(Queue) {}
	q := Queue{"org", "repo", "main"}
	if _, err := s.TrackCleanup(q, "stage", "sha", 1, map[int]string{1: "head"}); err != nil {
		t.Fatal(err)
	}
	for _, result := range []string{"sent", "active", "active", "cancelled"} {
		state, err := s.Read(q)
		if err != nil || len(state.Pending) != 1 {
			t.Fatalf("pending: %+v %v", state.Pending, err)
		}
		e := state.Pending[0]
		e.Result = result
		if err := s.Finish(e); err != nil {
			t.Fatal(err)
		}
	}
	var got []string
	if err := s.Deliver(q, func(e Event) bool {
		got = append(got, e.Result)
		return true
	}); err != nil || strings.Join(got, ",") != ",sent,active,cancelled" {
		t.Fatalf("replay: %v %v", got, err)
	}
}
