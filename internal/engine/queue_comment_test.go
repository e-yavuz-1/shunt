package engine

import (
	"strings"
	"testing"
)

func TestPublicQueueLinks(t *testing.T) {
	const internal = "https://forge.example.org/git"
	const public = "https://public.example.org/code"
	const run = "/o/r/actions/runs/7"
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", InstanceURL: internal, PublicURL: public, QueueComments: true}, m, m)
	drive(e, 1)
	m.runURLs[e.active[0].stagingSHA] = internal + run
	drive(e, 2)
	for _, bodies := range [][]string{m.queueComments[1], m.comments[1]} {
		got := strings.Join(bodies, "\n")
		if strings.Contains(got, internal) || !strings.Contains(got, public+run) {
			t.Errorf("expected a public run link in %q", got)
		}
	}
}

func TestTerminalCommentLeavesQueueCache(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", QueueComments: true}, m, m)
	drive(e, 3)
	if len(e.queueComments) != 0 || len(e.terminalQueueComments) != 0 {
		t.Error("landed PR retained in queue cache")
	}
	updates := m.queueComments[1]
	if len(updates) == 0 || !strings.Contains(updates[len(updates)-1], "Outcome: terminal") {
		t.Fatalf("terminal comment lost: %v", updates)
	}
}

func TestQueueCommentIdentifiesReleasedPR(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	e := New(Config{Base: "main", QueueComments: true}, m, m)
	for range 2 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []int{1, 2, 3} {
		if got := e.queueComments[n]; got == "" || strings.Contains(got, "released to forge") != (n == 1) {
			t.Errorf("only PR 1 was released, PR %d shows %q", n, got)
		}
	}
}
