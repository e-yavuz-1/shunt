package engine

import (
	"context"
	"errors"
	"testing"
	"time"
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
