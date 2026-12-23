package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/hold"
)

type retirementForge struct {
	*mock
	heads map[string]string
	fail  bool
}

func (f *retirementForge) BranchSHA(_ context.Context, _, _, branch string) (string, error) {
	if branch == "main" {
		return "base", nil
	}
	return f.heads[branch], nil
}

func (f *retirementForge) DeleteBranch(_ context.Context, _, _, branch string) error {
	if f.fail {
		f.fail = false
		return errors.New("temporary failure")
	}
	delete(f.heads, branch)
	return nil
}

func TestRetirementSkipsOtherQueuesAndUnknownNames(t *testing.T) {
	f := &retirementForge{mock: newMock(-1, 1), heads: map[string]string{"stage-100-1": "sha", "stage-unknown": "sha"}}
	e, store, other := holdEngine(t, 0, f.mock)
	e.fc = f
	other.Base = "release"
	store.Publish(other, map[string]hold.Batch{"stage-100-1": {SHA: "sha"}})
	for _, branch := range []string{"stage-100-1", "stage-unknown"} {
		e.retireStage(t.Context(), retiredStage{Branch: branch, SHA: "sha"})
		if f.heads[branch] != "sha" {
			t.Errorf("unexpected cleanup of %s", branch)
		}
	}
}

func TestCleanupRetriesAfterNormalRetirement(t *testing.T) {
	f := &retirementForge{mock: newMock(-1, 1), heads: make(map[string]string), fail: true}
	e := New(Config{Base: "main", StagingBranch: "stage"}, f, f)
	drive(e, 1)
	a := e.active[0]
	f.heads[a.stagingBranch] = a.stagingSHA
	e.cleanupBatch(t.Context(), a)
	if len(f.heads) != 1 || len(e.retired) != 1 {
		t.Fatal("lost interrupted delete")
	}
	now := time.Now().Add(time.Minute)
	e.now = func() time.Time { return now }
	drive(e, 1)
	if len(f.heads) != 0 || len(e.retired) != 0 {
		t.Fatal("did not retry verified branch cleanup")
	}
}

func TestInterruptedStageRetirement(t *testing.T) {
	for _, tc := range []struct {
		name          string
		changed, fail bool
	}{
		{"restart", false, false},
		{"retry", false, true},
		{"changed branch", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &retirementForge{mock: newMock(-1, 1), heads: make(map[string]string), fail: tc.fail}
			cfg := Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", Checkpoint: &memoryCheckpointStore{}}
			first := New(cfg, f, f)
			drive(first, 1)
			a := first.active[0]
			f.heads[a.stagingBranch] = a.stagingSHA
			if tc.changed {
				f.heads[a.stagingBranch] = "different"
			}
			e := New(cfg, f, f)
			f.runStatus = "running"
			drive(e, 1)
			if len(e.active) != 1 || e.active[0].stagingBranch == a.stagingBranch {
				t.Fatal("recovery did not stage a replacement")
			}
			if tc.fail && f.heads[a.stagingBranch] == "" {
				t.Fatal("retried cleanup in the same tick")
			}
			now := time.Now().Add(time.Minute)
			e.now = func() time.Time { return now }
			drive(e, 1)
			if _, exists := f.heads[a.stagingBranch]; exists != tc.changed {
				t.Fatalf("old branch exists=%t, changed=%t", exists, tc.changed)
			}
		})
	}
}

func TestCleanupSurvivesRepeatedRestart(t *testing.T) {
	f := &retirementForge{mock: newMock(-1, 1), heads: map[string]string{"stage-100-1": "sha"}, fail: true}
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", Checkpoint: &memoryCheckpointStore{}}
	now := time.Now()
	for i := 0; i < 3; i++ {
		e := New(cfg, f, f)
		e.now = func() time.Time { return now }
		if err := e.loadCheckpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if i == 0 {
			e.retireStage(t.Context(), retiredStage{Branch: "stage-100-1", SHA: "sha"})
		} else {
			e.retireOne(t.Context())
		}
		if err := e.saveCheckpoint(t.Context()); err != nil {
			t.Fatal(err)
		}
		if i < 2 && len(f.heads) == 0 {
			t.Fatal("restart bypassed retry delay")
		}
		now = now.Add(16 * time.Second)
	}
	if len(f.heads) != 0 {
		t.Fatal("lost deferred cleanup across restarts")
	}
}
