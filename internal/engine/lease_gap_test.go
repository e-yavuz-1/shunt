package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
)

type gapLease struct {
	holderQueueLease
	err error
}

func (l *gapLease) RenewLeaseIfHolder(_ context.Context, _ checkpoint.QueueKey, holder string, _ time.Duration) (bool, error) {
	return l.holder == holder && l.err == nil, l.err
}

func TestLeaseGap(t *testing.T) {
	for _, mode := range []string{"same", "replaced", "error"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			m.runStatus = "running"
			reads := 0
			m.beforeRunStatus = func(string) { reads++ }
			store := &memoryCheckpointStore{}
			lease := &gapLease{}
			e := New(Config{
				Owner: "o", Repo: "r", Base: "main", StagingBranch: "mq/main/staging",
				Checkpoint: store, Lease: lease, LeaseHolderID: "a", LeaseTTL: 45 * time.Second,
			}, m, m)
			now := time.Now()
			e.now = func() time.Time { return now }
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			now = now.Add(time.Minute)
			switch mode {
			case "replaced":
				lease.holder = "b"
			case "error":
				lease.err = errors.New("renewal failed")
			}
			err := e.Reconcile(t.Context())
			if !errors.Is(err, lease.err) {
				t.Fatalf("reconcile: %v, want %v", err, lease.err)
			}
			wantReads := 0
			if mode == "same" {
				wantReads = 1
			}
			if reads != wantReads || len(m.staged) != 1 || store.loads != 1 {
				t.Fatalf("reads=%d staged=%v loads=%d", reads, m.staged, store.loads)
			}
			if mode != "same" {
				lease.err = nil
				lease.holder = ""
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
				if reads != 0 || len(m.staged) != 2 || store.loads != 2 {
					t.Fatal("lost continuity must reload the durable checkpoint")
				}
			}
		})
	}
}
