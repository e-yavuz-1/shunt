package engine

import (
	"testing"

	"github.com/rbtr/shunt/internal/checkpoint"
)

func TestRestoreUsesValidatedHead(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "mq/main/staging"}, m, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot := e.snapshot()
	snapshot.Active[0].Outcome = "success"
	reads := 0
	m.beforeGetPR = func(n int) {
		reads++
		if reads > 1 {
			m.prs[n].Head.Sha = "replacement"
		}
	}
	restarted := New(e.cfg, m, m)
	if err := restarted.applySnapshot(t.Context(), snapshot); err != nil {
		t.Fatal(err)
	}
	if reads != 1 || len(restarted.active) != 1 || restarted.active[0].prs[0].Head.Sha != snapshot.Active[0].PRs[0].HeadSHA {
		t.Fatal("restored gate outcome must stay attached to the validated head")
	}
}

func TestRestoreDropsStaleHeldWorkAndKeepsReceipts(t *testing.T) {
	m := newMock(1, 1, 2)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "mq/main/staging"}, m, m)
	for range 4 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	snapshot := e.snapshot()
	if len(snapshot.Trees) != 1 || len(snapshot.Trees[0].Held) != 1 {
		t.Fatal("missing held leaf")
	}
	snapshot.TransitionOutbox = []checkpoint.OutboxTransitionSnapshot{{Kind: "merged", EventID: "receipt", PRs: []int{3}}}
	m.prs[1].Head.Sha = "replacement"
	restarted := New(e.cfg, m, m)
	if err := restarted.applySnapshot(t.Context(), snapshot); err != nil {
		t.Fatal(err)
	}
	if len(restarted.trees) != 0 || len(restarted.outbox) != 1 || restarted.outbox[0].t.EventID != "receipt" {
		t.Fatal("a stale tree must not invalidate terminal receipts")
	}
}

func TestRestoreRetriesTransientRead(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "mq/main/staging"}, m, m)
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	snapshot := e.snapshot()
	restarted := New(e.cfg, m, m)
	m.getPRErrors[1] = 1
	if err := restarted.applySnapshot(t.Context(), snapshot); err == nil {
		t.Fatal("expected read failure")
	}
	if err := restarted.applySnapshot(t.Context(), snapshot); err != nil || len(restarted.active) != 1 {
		t.Fatalf("retry: %v", err)
	}
}

func TestMissingGateRetryPreservesAcceptedPrefix(t *testing.T) {
	m := newMock(2, 1, 2, 3)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "mq/main/staging"}, m, m)
	for range 7 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(e.active) != 1 || len(m.staged) != 3 || len(m.staged[2]) != 2 {
		t.Fatalf("unexpected frontier: %v", m.staged)
	}
	m.runStatusSet = true
	e.active[0].phaseSince = e.now().Add(-missingGateGrace(0))
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.staged) != 4 || len(m.staged[3]) != 2 || m.staged[3][0] != 1 || m.staged[3][1] != 2 {
		t.Fatalf("retry lost the tested prefix: %v", m.staged)
	}
}
