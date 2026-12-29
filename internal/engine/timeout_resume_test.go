package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type timeoutForge struct {
	*mock
	fault    string
	restores int
}

func (f *timeoutForge) AutomergeState(ctx context.Context, owner, repo string, n int) (forge.AutomergeState, error) {
	if (f.fault == "timeline" && f.latestStatus[n].Status == "error") ||
		(f.fault == "restored timeline" && f.restores == 1) {
		f.fault = ""
		return forge.AutomergeState{}, forge.ErrUnavailable
	}
	return f.mock.AutomergeState(ctx, owner, repo, n)
}

func (f *timeoutForge) ScheduleAutomerge(ctx context.Context, owner, repo string, n int, style, head string) (forge.ScheduleAutomergeResult, error) {
	f.restores++
	if f.fault == "listing" {
		f.listErr = forge.ErrUnavailable
	}
	return f.mock.ScheduleAutomerge(ctx, owner, repo, n, style, head)
}

func TestTimeoutResume(t *testing.T) {
	for _, fault := range []string{"timeline", "restored timeline", "listing", "pending"} {
		t.Run(fault, func(t *testing.T) {
			f := &timeoutForge{mock: newMock(-1, 1)}
			e := New(Config{Base: "main", StatusCtx: "merge-queue"}, f, f)
			now := time.Now()
			e.now = func() time.Time { return now }
			for range 2 {
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if fault == "restored timeline" {
				// Consume the schedule so restoring it creates a new event.
				f.failNativeMerge = 1
				f.advanceNative()
			}
			now = now.Add(nativeMergeTimeout + time.Second)
			f.fault = fault
			if fault == "pending" {
				f.failStatusState, f.failStatusCount = "pending", 1
			}
			// Reconcile defers ErrUnavailable to the next tick.
			if err := e.Reconcile(t.Context()); (err != nil) != (fault == "pending") || f.latestStatus[1].Status != "error" {
				t.Fatalf("expected interrupted timeout, got %v, %v", err, f.statuses)
			}
			f.listErr = nil
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got := f.latestStatus[1]; got.Status != "pending" || got.Description != queueRestoreDescription {
				t.Fatalf("expected pending after restoration, got %+v, strikes %v", got, e.mergeStrikes)
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(f.staged) != 2 || f.restores != 1 || e.mergeStrikes["head-1"] != 1 || f.latestStatus[1].Status == "success" {
				t.Fatalf("expected one recovery and fresh staging, got %v, %v, %v", f.staged, f.calls, e.mergeStrikes)
			}
		})
	}
}
