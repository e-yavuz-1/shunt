package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
)

type scanLease struct {
	calls int
	lose  bool
}

func (l *scanLease) AcquireLease(context.Context, checkpoint.QueueKey, string, time.Duration) (bool, error) {
	l.calls++
	return !l.lose || l.calls == 1, nil
}

type slowAdmission struct{ *mock }

func (m slowAdmission) AutomergeState(ctx context.Context, owner, repo string, n int) (forge.AutomergeState, error) {
	select {
	case <-ctx.Done():
		return forge.AutomergeState{}, ctx.Err()
	case <-time.After(10 * time.Millisecond):
		return m.mock.AutomergeState(ctx, owner, repo, n)
	}
}

func TestLeaseDuringLongAdmission(t *testing.T) {
	for _, lose := range []bool{false, true} {
		m := newMock(-1, 1, 2, 3, 4, 5, 6, 7, 8)
		lease := &scanLease{lose: lose}
		store := &memoryCheckpointStore{}
		e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", Lease: lease, LeaseTTL: 200 * time.Millisecond, Checkpoint: store}, slowAdmission{m}, m)
		err := e.Reconcile(t.Context())
		if lease.calls < 2 {
			t.Fatalf("scan never renewed ownership: %v", err)
		}
		if lose {
			if len(m.staged) > 0 || store.saves != 0 {
				t.Fatal("worked after losing ownership")
			}
		} else if err != nil || len(m.staged) != 1 || store.saves != 1 {
			t.Fatalf("long scan failed: stages=%v saves=%d err=%v", m.staged, store.saves, err)
		}
	}
}
