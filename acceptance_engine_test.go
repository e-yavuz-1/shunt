package engine

import (
	"context"
	"errors"
	"log/slog"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type acceptanceGateChange struct{ *mock }

func (f acceptanceGateChange) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	f.runStatus = "failure"
	return f.mock.ListOpenPRs(ctx, owner, repo, base)
}

func TestAcceptanceScan(t *testing.T) {
	m := newMock(-1, 1)
	e, _, _ := holdEngine(t, 0, m)
	drive(e, 1)
	e.fc = acceptanceGateChange{m}
	drive(e, 1)
	if m.runStatus != "failure" {
		t.Fatal("scan not reached")
	}
	if m.latestStatus[1].Status == "success" {
		t.Fatal("released after staging failed during scan")
	}
}

type acceptedWrite struct {
	*mock
	hide bool
}

func (f *acceptedWrite) LatestCommitStatus(ctx context.Context, owner, repo, sha, name string) (forge.CommitStatus, bool, error) {
	if f.hide {
		return forge.CommitStatus{}, false, nil
	}
	return f.mock.LatestCommitStatus(ctx, owner, repo, sha, name)
}

func (f *acceptedWrite) GetPR(ctx context.Context, owner, repo string, n int) (forge.PullRequest, error) {
	pr, err := f.mock.GetPR(ctx, owner, repo, n)
	if f.hide && f.nativePending[n] != "" {
		f.advanceNative()
	}
	return pr, err
}

func TestAcceptanceConfirmed(t *testing.T) {
	m := newMock(-1, 1, 2)
	f := &acceptedWrite{mock: m}
	cfg := traceEngine(m, 4).cfg
	cfg.Policy.VerifyMergeTrees = true
	e := New(cfg, f, &treeStager{mock: m, mode: "different"})
	drive(e, 2)
	if m.nativePending[1] == "" || len(e.active) != 1 || e.active[0].releasedPR != 1 {
		t.Fatal("missing accepted write")
	}
	f.hide = true
	drive(e, 1)
	f.hide = false
	drive(e, 3)
	if !strings.Contains(e.treeHold, "merge_tree_mismatch") || len(m.staged) != 1 {
		t.Fatalf("missed native mismatch: hold=%q merged=%v stages=%v", e.treeHold, m.merged, m.staged)
	}
}

func TestAcceptanceDeadline(t *testing.T) {
	m := newMock(-1, 1)
	e, s, _ := holdEngine(t, 0, m)
	s.MaxTests = 1
	e.cfg.GateTimeout = time.Minute
	m.runStatus = "running"
	drive(e, 1)
	e.now = func() time.Time { return time.Now().Add(time.Hour) }
	m.runStatusErr = forge.ErrUnavailable
	drive(e, 1)
	m.runStatusErr = nil
	drive(e, 2)
	if len(m.staged) > 1 {
		t.Fatal("duplicated busy workflow", m.staged)
	}
}

func TestContinuousQueue(t *testing.T) { continuousQueue(t, 0) }
func TestFixedQueue(t *testing.T) { continuousQueue(t, 1000) }

func continuousQueue(t *testing.T, batches int) {
	m := newMock(-1)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.Checkpoint = &memoryCheckpointStore{}
	e.cfg.Reports = &Reports{TraceAttempts: 32}
	e.cfg.Logger = slog.New(slog.DiscardHandler)
	e = New(e.cfg, m, m)
	start := time.Now()
	next := time.Minute
	for b := 1; ; b++ {
		// Bound the fake forge's logs without replacing the running engine.
		head, seq := m.branchHead, m.eventSeq
		*m = *newMock(-1)
		m.branchHead, m.eventSeq = head, seq
		for i := 1; i <= 10; i++ {
			m.addPR(10*(b-1) + i)
		}
		m.listErr = errors.New("temporary outage")
		if err := e.Reconcile(t.Context()); err == nil || len(m.staged) != 0 {
			t.Fatal("unexpected admission during outage", b, err)
		}
		m.listErr = nil
		for tick := 0; tick < 20; tick++ {
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(b, tick, err)
			}
			for _, tr := range e.Transitions() {
				if tr.Kind == "landed" {
					e.AckTransitions([]string{tr.EventID})
				}
			}
			m.advanceNative()
			if tick == 1 && b%100 == 0 {
				e = New(e.cfg, m, m)
			}
		}
		if len(m.staged) != 1 || len(m.merged) != 10 || len(e.history.Attempts) != min(b, 32) || e.history.Attempts[len(e.history.Attempts)-1].Decision != "merged" {
			t.Fatal("inconsistent queue", b, m.staged, m.merged, len(e.history.Attempts))
		}
		for i, n := range m.merged {
			if n != 10*(b-1)+i+1 {
				t.Fatal("merge order", b, n)
			}
		}
		if b == batches {
			t.Logf("fixed elapsed_ms=%d batches=%d saves=%d", time.Since(start).Milliseconds(), b, e.cfg.Checkpoint.(*memoryCheckpointStore).saves)
			return
		}
		if time.Since(start) >= next {
			runtime.GC()
			var stats runtime.MemStats
			runtime.ReadMemStats(&stats)
			t.Logf("continuous elapsed=%s batches=%d restarts=%d heap_KiB=%d goroutines=%d", time.Since(start), b, b/100, stats.HeapAlloc/1024, runtime.NumGoroutine())
			if next >= 10*time.Minute {
				return
			}
			next += time.Minute
		}
	}
}
