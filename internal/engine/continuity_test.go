package engine

import (
	"fmt"
	"testing"
	"time"
)

func TestLeaseTakeoverBetweenSuccessfulAcquisitions(t *testing.T) {
	m := newMock(2, 1, 2)
	store := &memoryCheckpointStore{}
	lease := &holderQueueLease{holder: "a"}
	cfg := Config{
		Owner: "o", Repo: "r", Base: "main", StagingBranch: "mq/main/staging",
		Checkpoint: store, Lease: lease, LeaseHolderID: "a", LeaseTTL: time.Minute,
	}
	a := New(cfg, m, m)
	cfg.LeaseHolderID = "b"
	b := New(cfg, m, m)
	now := time.Now()
	a.now = func() time.Time { return now }
	b.now = a.now
	tick := func(e *Engine) {
		t.Helper()
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}

	tick(a)
	// A sleeps through B's entire tenure, never seeing a refused lease.
	now = now.Add(cfg.LeaseTTL)
	lease.holder = "b"
	tick(b) // Restore the batch.
	tick(b) // Split it without losing B's active state.
	now = now.Add(cfg.LeaseTTL)
	lease.holder = "a"
	tick(a) // Resume B's split, not A's original active batch.
	if got := fmt.Sprint(m.staged); got != "[[1 2] [1 2] [1]]" || store.loads != 3 {
		t.Fatalf("staged %s, loads %d, want first split and three checkpoint loads", got, store.loads)
	}
}
