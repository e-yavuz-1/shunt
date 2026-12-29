package engine

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

type restoredForge struct {
	*mock
	tip string
	err error
}

func (f *restoredForge) BranchHead(context.Context, string, string, string) (string, error) {
	return f.tip, f.err
}

func TestRestoreStagingBranch(t *testing.T) {
	for _, mode := range []string{"owned", "moved", "foreign", "protected", "missing", "retry"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			store := &memoryCheckpointStore{}
			cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Checkpoint: store}
			if err := New(cfg, m, m).Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if store.saved == nil || len(store.saved.Active) != 1 {
				t.Fatal("expected one checkpointed batch")
			}
			a := &store.saved.Active[0]
			f := &restoredForge{mock: m, tip: a.StagingSHA}
			m.prs[1].State = "closed"
			switch mode {
			case "moved":
				f.tip = "other"
			case "foreign":
				a.StagingBranch = "stage-manual-1"
			case "protected":
				m.protection.RuleName = "stage-*"
			case "missing":
				f.err = forge.ErrNotFound
			case "retry":
				f.err = errors.New("read failed")
			}
			e := New(cfg, f, m)
			if mode == "retry" {
				if err := e.Reconcile(t.Context()); err == nil || store.saved == nil || e.checkpointLoaded {
					t.Fatal("lost recovery state after a failed read")
				}
				f.err = nil
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			calls := strings.Join(m.calls, " ")
			want := 0
			if mode == "owned" || mode == "retry" {
				want = 1
			}
			if strings.Count(calls, "delete:") != want || want == 1 && !slices.Contains(m.calls, "delete:"+a.StagingBranch) ||
				strings.Contains(calls, "status:success") || !store.deleted {
				t.Fatalf("calls=%s idle=%v", calls, store.deleted)
			}
		})
	}
}

func TestCleanupMovedBranch(t *testing.T) {
	for _, tip := range []string{"stage", "other"} {
		f := &restoredForge{mock: newMock(-1, 1), tip: tip}
		e := New(Config{Base: "main"}, f, f.mock)
		a := &activeBatch{stagingBranch: "mq/main/staging-1", stagingSHA: "stage"}
		e.active = []*activeBatch{a}
		e.cleanupBatch(t.Context(), a)
		if slices.Contains(f.calls, "delete:"+a.stagingBranch) != (tip == "stage") {
			t.Errorf("tip=%s calls=%v", tip, f.calls)
		}
	}
}

func TestCleanupRetainsBase(t *testing.T) {
	f := &restoredForge{mock: newMock(-1, 1), tip: "stage"}
	e := New(Config{Base: "stage-123-1", StagingBranch: "stage"}, f, f.mock)
	a := &activeBatch{stagingBranch: e.cfg.Base, stagingSHA: f.tip}
	e.active = []*activeBatch{a}
	e.cleanupBatch(t.Context(), a)
	if len(e.active) != 0 {
		t.Fatal("batch still active after cleanup")
	}
	if slices.Contains(f.calls, "delete:"+e.cfg.Base) {
		t.Fatal("deleted the base branch")
	}
}
