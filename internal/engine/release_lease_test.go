package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type slowRelease struct{ *mock }

func (m slowRelease) AutomergeState(ctx context.Context, owner, repo string, n int) (forge.AutomergeState, error) {
	select {
	case <-ctx.Done():
		return forge.AutomergeState{}, ctx.Err()
	case <-time.After(150 * time.Millisecond):
		return m.mock.AutomergeState(ctx, owner, repo, n)
	}
}

func TestLeaseDuringRelease(t *testing.T) {
	for _, lose := range []bool{false, true} {
		m := newMock(-1, 1)
		lease := &scanLease{}
		e := New(Config{Base: "main", StatusCtx: "queue", Lease: lease, LeaseTTL: 500 * time.Millisecond}, m, m)
		drive(e, 1)
		e.fc = slowRelease{m}
		lease.calls, lease.lose = 0, lose
		err := e.Reconcile(t.Context())
		if lease.calls < 2 || lose && len(m.statuses) != 0 || !lose && (err != nil || m.nativePending[1] == "") {
			t.Fatalf("lose=%t attempts=%d statuses=%v err=%v", lose, lease.calls, m.statuses, err)
		}
	}
}
