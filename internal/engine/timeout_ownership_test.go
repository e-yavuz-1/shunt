package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

type grantDuringRestore struct{ *mock }

func (f grantDuringRestore) ScheduleAutomerge(ctx context.Context, owner, repo string, n int, style, head string) (forge.ScheduleAutomergeResult, error) {
	result, err := f.mock.ScheduleAutomerge(ctx, owner, repo, n, style, head)
	if err == nil && result.Eligible {
		err = f.mock.SetCommitStatus(ctx, owner, repo, head, "queue", "success", landingSuccessDescription, "https://example.org/commit/other")
	}
	return result, err
}

func TestTimeoutRestorePreservesNewGrant(t *testing.T) {
	m := newMock(-1, 1)
	m.failNativeMerge = 1
	e := traceEngine(m, 4)
	e.fc = grantDuringRestore{m}
	drive(t, e, 2)
	m.advanceNative()
	e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
	drive(t, e, 1)
	if status := m.latestStatus(1); len(m.scheduled) != 1 || status.Status != "success" || status.TargetURL != "https://example.org/commit/other" {
		t.Fatalf("restore replaced a concurrent grant: scheduled=%v statuses=%v", m.scheduled, m.statuses)
	}
}

func TestRestartAfterTimeoutRevokedUncheckpointedGrant(t *testing.T) {
	m := newMock(-1, 1)
	cfg := traceEngine(m, 4).cfg
	store := cfg.Checkpoint.(*memoryCheckpointStore)
	f := &releaseForge{treeForge: treeForge{m}, store: store}
	drive(t, New(cfg, f, m), 2)
	if f.at == nil || len(f.at.Active) != 1 || f.at.Active[0].ReleasedPR != 0 || m.latestStatus(1).Status != "success" {
		t.Fatal("expected release with a durable intent")
	}

	// Crash before checkpointing delivery. Recovery times out and revokes
	// the grant, then crashes before it can save the requeue.
	store.saved = f.at
	expired := func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
	e := New(cfg, f, m)
	e.now = expired
	if err := e.loadCheckpoint(t.Context()); err != nil {
		t.Fatal(err)
	}
	b := f.at.Active[0]
	if ok, err := e.revokeRelease(t.Context(), *m.prs[1], b.StagingSHA, b.PhaseSince, false); err != nil || !ok || m.latestStatus(1).Status != "error" {
		t.Fatalf("revocation: %v statuses=%v", err, m.statuses)
	}

	e = New(cfg, f, m)
	e.now = expired
	drive(t, e, 2)
	if len(m.staged) != 2 || m.latestStatus(1).Status == "success" {
		t.Fatalf("expected a fresh test before another grant: staged=%v statuses=%v", m.staged, m.statuses)
	}
}
