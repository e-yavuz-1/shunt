package engine

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"
)

type timeoutWriter struct {
	*mock
	loseBlock bool
	legacy    bool
}

func (f *timeoutWriter) HasStatusTarget() bool { return !f.legacy }

func (f *timeoutWriter) SetCommitStatus(ctx context.Context, owner, repo, sha, name, state, desc, target string) error {
	if err := f.mock.SetCommitStatus(ctx, owner, repo, sha, name, state, desc, target); err != nil {
		return err
	}
	if f.loseBlock && state == "error" {
		f.loseBlock = false
		return errors.New("lost timeout response")
	}
	return nil
}

func timedOutRelease(t *testing.T, f *timeoutWriter) *Engine {
	t.Helper()
	e := New(Config{Base: "main", StatusCtx: "queue"}, f, f.mock)
	now := time.Now()
	e.now = func() time.Time { return now }
	for range 2 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if s := f.latestStatus[1]; s.Status != "success" || s.TargetURL == "" {
		t.Fatalf("expected an identified release, got %+v", s)
	}
	now = now.Add(nativeMergeTimeout + time.Second)
	return e
}

func TestLostTimeoutBlockResponse(t *testing.T) {
	f := &timeoutWriter{mock: newMock(-1, 1), loseBlock: true}
	e := timedOutRelease(t, f)
	if err := e.Reconcile(t.Context()); err == nil || f.latestStatus[1].Status != "error" {
		t.Fatalf("expected committed block with lost response: %v %v", err, f.statuses)
	}
	for range 2 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	want := []string{"head-1:pending", "head-1:success", "head-1:error", "head-1:pending"}
	if !slices.Equal(f.statuses, want) || len(f.staged) != 2 || e.mergeStrikes["head-1"] != 1 {
		t.Fatalf("expected one recovery and fresh staging: %v %v %v", f.statuses, f.staged, e.mergeStrikes)
	}
}

func TestTimeoutReleaseOwnership(t *testing.T) {
	for _, mode := range []string{"foreign", "missing", "legacy"} {
		t.Run(mode, func(t *testing.T) {
			f := &timeoutWriter{mock: newMock(-1, 1), legacy: mode == "legacy"}
			e := timedOutRelease(t, f)
			status := f.latestStatus[1]
			status.TargetURL = ""
			if mode == "foreign" {
				status.TargetURL = e.commitURL("different-stage")
			}
			f.latestStatus[1] = status
			writes := len(f.statuses)
			err := e.Reconcile(t.Context())
			if f.legacy {
				if err != nil || f.latestStatus[1].Status != "pending" || e.mergeStrikes["head-1"] != 1 {
					t.Fatalf("legacy timeout: %v %v", err, f.statuses)
				}
				return
			}
			if mode == "missing" && err == nil {
				t.Fatal("missing release identity was not reported")
			}
			if len(f.statuses) != writes || slices.Contains(f.calls, "schedule:1") || e.mergeStrikes["head-1"] != 0 {
				t.Fatalf("recovered an unverified success: %v %v", f.statuses, f.calls)
			}
		})
	}
}
