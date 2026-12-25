package engine

import (
	"fmt"
	"strings"
	"testing"
)

func TestAdmissionNeverSchedules(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.scheduleLive[1] = false // Cancellation after the timeline read.
	e := New(Config{Owner: "o", Repo: "r", Base: "main"}, m, m)
	if _, err := e.readyNumbers(t.Context()); err != nil {
		t.Fatal(err)
	}
	if m.scheduleLive[1] || strings.Contains(fmt.Sprint(m.calls), "schedule:") {
		t.Fatalf("admission changed or probed the schedule: %v", m.calls)
	}
}

func TestRetryRetainsMissingBase(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.prs[1].Base.Ref = ""
	e := New(Config{Owner: "o", Repo: "r", Base: "main"}, m, m)
	e.enqueue([]int{1, 2})
	started, err := e.startNext(t.Context())
	if started || err == nil || !strings.Contains(err.Error(), "base") || fmt.Sprint(e.pending) != "[[1 2]]" {
		t.Fatalf("started=%t err=%v pending=%v", started, err, e.pending)
	}
	m.prs[1].Base.Ref = "main"
	if _, err := e.startNext(t.Context()); err != nil || fmt.Sprint(m.staged) != "[[1 2]]" {
		t.Fatalf("retry staged=%v err=%v", m.staged, err)
	}
}
