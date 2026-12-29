package engine

import (
	"context"
	"errors"
	"testing"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/gitops"
)

type failingStageStore struct {
	memoryCheckpointStore
	err error
}

func (s *failingStageStore) SaveQueue(ctx context.Context, snapshot checkpoint.QueueSnapshot) error {
	if s.err != nil {
		return s.err
	}
	return s.memoryCheckpointStore.SaveQueue(ctx, snapshot)
}

type cancelAfterStage struct {
	*mock
	cancel context.CancelFunc
}

func (s cancelAfterStage) BuildStaging(ctx context.Context, base, branch string, refs []gitops.MergedRef) (gitops.Staging, int, error) {
	stage, n, err := s.mock.BuildStaging(ctx, base, branch, refs)
	s.cancel()
	return stage, n, err
}

func TestReleaseRequiresSavedStage(t *testing.T) {
	for _, mode := range []string{"failed", "interrupted", "takeover"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			lease := &gapLease{}
			store := &failingStageStore{err: errors.New("checkpoint unavailable")}
			cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage",
				Checkpoint: store, Lease: lease, LeaseHolderID: "a"}
			e := New(cfg, m, m)
			ctx := t.Context()
			want := store.err
			if mode != "failed" {
				var cancel context.CancelFunc
				ctx, cancel = context.WithCancel(ctx)
				defer cancel()
				e.st = cancelAfterStage{m, cancel}
				want = context.Canceled
			}
			if err := e.Reconcile(ctx); !errors.Is(err, want) || len(m.staged) != 1 || store.saved != nil {
				t.Fatalf("first reconcile: err=%v staged=%v saved=%v", err, m.staged, store.saved)
			}
			if mode == "takeover" {
				lease.holder = "b"
				store.err = nil
				if err := e.Reconcile(t.Context()); err != nil || store.saves != 0 || len(m.statuses) != 0 {
					t.Fatalf("standby: err=%v saves=%d statuses=%v", err, store.saves, m.statuses)
				}
				m.addPR(2)
				store.saved = &checkpoint.QueueSnapshot{Key: e.queueKey(), Pending: [][]int{{2}}}
				lease.holder = ""
				e.st = m
				if err := e.Reconcile(t.Context()); err != nil || store.saves != 1 || len(m.staged) != 2 ||
					len(m.staged[1]) != 1 || m.staged[1][0] != 2 || len(m.statuses) != 0 {
					t.Fatalf("reacquisition: err=%v saves=%d staged=%v statuses=%v", err, store.saves, m.staged, m.statuses)
				}
				return
			}
			if err := e.Reconcile(t.Context()); !errors.Is(err, store.err) || len(m.statuses) != 0 {
				t.Fatalf("release without a saved stage: err=%v statuses=%v", err, m.statuses)
			}
			store.err = nil
			m.beforeRunStatus = func(sha string) {
				if store.saved == nil || len(store.saved.Active) != 1 || store.saved.Active[0].StagingSHA != sha ||
					store.saved.Active[0].StagingBranch != m.stagingBranches[0] {
					t.Fatal("gate evaluated before saving the original staging attempt")
				}
			}
			if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 1 || m.nativePending[1] == "" {
				t.Fatalf("retry: err=%v staged=%v pending=%v", err, m.staged, m.nativePending)
			}
		})
	}
}
