package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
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

type pagedForge struct {
	*mock
	client *forge.Client
}

func (p pagedForge) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	return p.client.ListOpenPRs(ctx, owner, repo, base)
}

func TestLeaseDuringOpenPRPages(t *testing.T) {
	for _, lose := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			page := r.URL.Query().Get("page")
			// Cross the renewal threshold, leaving room for the shared
			// limiter to wait half a second before the first request.
			time.Sleep(1100 * time.Millisecond)
			w.Header().Set("X-Total-Count", "2")
			fmt.Fprintf(w, `[{"number":%s,"state":"open","base":{"ref":"main"},"head":{"sha":"head-%s"}}]`, page, page)
		}))
		m := newMock(-1, 1, 2)
		lease := &scanLease{lose: lose}
		store := &memoryCheckpointStore{}
		e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", Lease: lease, LeaseTTL: 4 * time.Second, Checkpoint: store}, pagedForge{m, forge.New(srv.URL, "token")}, m)
		err := e.Reconcile(t.Context())
		srv.Close()
		if lose {
			if err == nil || lease.calls < 2 || len(m.staged) != 0 || store.saves != 0 {
				t.Fatalf("lost lease: calls=%d staged=%v saves=%d err=%v", lease.calls, m.staged, store.saves, err)
			}
		} else if err != nil || fmt.Sprint(m.staged) != "[[1 2]]" || store.saves != 1 {
			t.Fatalf("paged scan: calls=%d staged=%v saves=%d err=%v", lease.calls, m.staged, store.saves, err)
		}
	}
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

type timelineForge struct {
	*mock
	client *forge.Client
}

func (f timelineForge) AutomergeState(ctx context.Context, owner, repo string, n int) (forge.AutomergeState, error) {
	return f.client.AutomergeState(ctx, owner, repo, n)
}

func TestLeaseDuringTimelinePages(t *testing.T) {
	for _, lose := range []bool{false, true} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(1100 * time.Millisecond)
			w.Header().Set("X-Total-Count", "2")
			fmt.Fprintf(w, `[{"id":%s,"type":"pull_cancel_scheduled_merge"}]`, r.URL.Query().Get("page"))
		}))
		m := newMock(-1, 1)
		lease := &scanLease{lose: lose}
		e := New(Config{Base: "main", StatusCtx: "queue", Lease: lease, LeaseTTL: 4 * time.Second}, timelineForge{m, forge.New(srv.URL, "token")}, m)
		err := e.Reconcile(t.Context())
		srv.Close()
		if lease.calls < 2 || (err != nil) != lose || len(m.staged) != 0 {
			t.Errorf("lose=%v calls=%d staged=%v err=%v", lose, lease.calls, m.staged, err)
		}
	}
}
