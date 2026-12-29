package engine

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type timeoutWriter struct {
	*mock
	loseBlock bool
	legacy    bool
}

func (f *timeoutWriter) LatestCommitStatus(ctx context.Context, owner, repo, sha, name string) (forge.CommitStatus, bool, error) {
	s, ok, err := f.mock.LatestCommitStatus(ctx, owner, repo, sha, name)
	// A forge may decode the same offset into a new location on every read.
	s.CreatedAt = s.CreatedAt.In(time.FixedZone("", 19800))
	return s, ok, err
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

func TestLostTimeoutBlockPreservesNewGrant(t *testing.T) {
	for _, stage := range []string{"same", "different"} {
		t.Run(stage, func(t *testing.T) {
			f := &timeoutWriter{mock: newMock(-1, 1), loseBlock: true}
			e := timedOutRelease(t, f)
			newer := f.latestStatus[1]
			if err := e.Reconcile(t.Context()); err == nil || f.latestStatus[1].Status != "error" {
				t.Fatal("expected lost block response")
			}
			newer.ID = f.latestStatus[1].ID + 1
			newer.CreatedAt = e.now()
			if stage == "different" {
				newer.TargetURL = e.commitURL("new-stage")
			}
			f.latestStatus[1] = newer
			if err := e.Reconcile(t.Context()); err != nil || f.latestStatus[1] != newer || e.mergeStrikes["head-1"] != 0 {
				t.Fatalf("recovered a newer grant: %v %v", err, f.statuses)
			}
		})
	}
}

func TestTimeoutPreservesNewGrant(t *testing.T) {
	for _, phase := range []string{"block", "restore", "retry"} {
		t.Run(phase, func(t *testing.T) {
			f := &timeoutWriter{mock: newMock(-1, 1)}
			e := timedOutRelease(t, f)
			newer := f.latestStatus[1]
			newer.ID++
			if phase != "block" {
				newer.TargetURL = e.commitURL("new-stage")
			}
			if phase == "retry" {
				f.failStatusState, f.failStatusCount = "pending", 1
				if err := e.Reconcile(t.Context()); err == nil {
					t.Fatal("expected pending write to fail")
				}
				f.latestStatus[1] = newer
			} else {
				reads := 0
				f.beforeAutomergeState = func(n int) {
					reads++
					if phase == "block" && reads == 2 || phase == "restore" && slices.Contains(f.calls, "schedule:1") {
						f.latestStatus[n] = newer
						f.beforeAutomergeState = nil
					}
				}
			}
			if err := e.Reconcile(t.Context()); err != nil || f.latestStatus[1] != newer {
				t.Fatalf("new grant lost during %s: %v, %+v", phase, err, f.latestStatus[1])
			}
		})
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

func TestRestartWithForeignRelease(t *testing.T) {
	for _, mode := range []string{"foreign", "missing", "late missing"} {
		t.Run(mode, func(t *testing.T) {
			f := &timeoutWriter{mock: newMock(-1, 1, 2)}
			e := New(Config{Base: "main", StatusCtx: "queue", MaxBatch: 1}, f, f.mock)
			old := forge.CommitStatus{Status: "success", Description: landingSuccessDescription, Context: "queue",
				CreatedAt: time.Now().Add(-2 * nativeMergeTimeout)}
			if mode == "foreign" {
				old.TargetURL = "https://forge.example/commit/other"
			}
			if mode == "late missing" {
				if err := e.Reconcile(t.Context()); err != nil || len(f.staged) != 1 || f.staged[0][0] != 1 {
					t.Fatalf("expected PR 1 staged before the grant: %v %v", f.staged, err)
				}
			}
			f.latestStatus[1] = old
			for range 5 {
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if f.latestStatus[1] != old || f.latestStatus[2].Status != "success" {
				t.Fatalf("expected only the unrelated release, got %v", f.statuses)
			}
		})
	}
}
