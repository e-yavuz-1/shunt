package hold

import (
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestCancelHoldReceiptConsistency(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	c := Command{ID: "stop", Action: "cancel_hold", Scope: "sha", PR: 1, SHA: strings.Repeat("a", 40), Run: 7, Stage: "stage", Reason: "review"}
	s.Publish(q, map[string]Batch{c.Stage: {SHA: "tip", Members: map[int]string{c.PR: c.SHA}}})
	var notified Event
	s.Notify = func(e Event) { notified = e }
	event, err := s.ApplySelected(q, "alice", c, "tip")
	if err != nil {
		t.Fatal(err)
	}
	for _, result := range []string{"sent", "active", "cancelled"} {
		event.Result = result
		if err := s.Finish(event); err != nil {
			t.Fatal(err)
		}
		event, err = s.Receipt(q, "alice", c)
		if err != nil || event.Result != result {
			t.Fatalf("receipt after %s: %v, %v", result, event, err)
		}
		state, err := s.Read(q)
		if err != nil || len(state.Holds) != 1 || !reflect.DeepEqual(state.Holds[0], event) {
			t.Fatalf("hold after %s: %v, want %v, err=%v", result, state.Holds, event, err)
		}
		if !reflect.DeepEqual(notified, event) {
			t.Fatalf("notification after %s: %v, want %v", result, notified, event)
		}
		if result == "cancelled" {
			if len(state.Pending) != 0 {
				t.Fatal("cancelled run still pending")
			}
		} else if len(state.Pending) != 1 || !reflect.DeepEqual(state.Pending[0], event) {
			t.Fatalf("pending after %s: %v, want %v", result, state.Pending, event)
		}
	}
}
