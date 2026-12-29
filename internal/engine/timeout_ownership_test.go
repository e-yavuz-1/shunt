package engine

import (
	"context"
	"strings"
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

type interruptedRestore struct {
	*mock
	interrupted bool
}

func (f *interruptedRestore) AutomergeState(ctx context.Context, owner, repo string, n int) (forge.AutomergeState, error) {
	if len(f.scheduled) > 0 && !f.interrupted {
		f.interrupted = true
		return forge.AutomergeState{}, forge.ErrUnavailable
	}
	return f.mock.AutomergeState(ctx, owner, repo, n)
}

func TestTimeoutRestoreRetriesTimeline(t *testing.T) {
	f := &interruptedRestore{mock: newMock(-1, 1)}
	f.failNativeMerge = 1
	e := New(Config{Base: "main", StatusCtx: "queue"}, f, f)
	drive(t, e, 2)
	f.advanceNative()
	e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
	drive(t, e, 2)
	if !f.interrupted || len(f.staged) != 1 || f.latestStatus(1).Description != queueRestoreDescription {
		t.Fatalf("expected interrupted read after restoration: %v %v", f.staged, f.calls)
	}
	drive(t, e, 1)
	if len(e.active) != 1 || !e.active[0].prs[0].Schedule.UpdatedAt.Equal(f.automergeAt[1]) ||
		len(f.staged) != 2 || strings.Count(strings.Join(f.calls, " "), "schedule:1") != 1 || e.mergeStrikes[1].Count != 1 || f.latestStatus(1).Status != "pending" {
		t.Fatalf("expected one strike and a fresh test for the restored event: %v %v %v", f.staged, f.calls, e.mergeStrikes)
	}
}

func TestRestartAfterTimeoutRevokedUncheckpointedGrant(t *testing.T) {
	m := newMock(-1, 1)
	cfg := traceEngine(m, 4).cfg
	store := cfg.Checkpoint.(*memoryCheckpointStore)
	f := &releaseForge{treeForge: treeForge{m}, store: store}
	drive(t, New(cfg, f, m), 2)
	if f.at == nil || len(f.at.Active) != 1 || f.at.Active[0].ReleasedPR != 0 || m.latestStatus(1).Status != "success" {
		t.Fatal("expected release after staging was saved")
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
	if !b.ReleasedAt.IsZero() || b.PhaseSince.IsZero() {
		t.Fatal("expected only the staging checkpoint")
	}
	if ok, err := e.revokeRelease(t.Context(), *m.prs[1], b.StagingSHA, b.PhaseSince, false); err != nil || !ok || m.latestStatus(1).Status != "error" {
		t.Fatalf("revocation: %v statuses=%v", err, m.statuses)
	}

	// The mock forge otherwise stamps all writes in the same wall-clock second.
	m.prStatuses[m.prs[1].Head.Sha][0].CreatedAt = b.PhaseSince.Add(nativeMergeTimeout)
	e = New(cfg, f, m)
	e.now = expired
	drive(t, e, 2)
	if len(m.staged) != 2 || m.latestStatus(1).Status == "success" {
		t.Fatalf("expected a fresh test before another grant: staged=%v statuses=%v", m.staged, m.statuses)
	}
}

func TestRestartWithPreviousExternalRevocation(t *testing.T) {
	for _, age := range []string{"older", "same second", "unknown"} {
		t.Run(age, func(t *testing.T) {
			m := newMock(-1, 1)
			cfg := traceEngine(m, 4).cfg
			cfg.Policy.ExternalMerger = true
			cfg.Policy.VerifyMergeTrees = true
			store := cfg.Checkpoint.(*memoryCheckpointStore)
			f := &releaseForge{treeForge: treeForge{m}, store: store}
			st := &treeStager{mock: m}
			e := New(cfg, f, st)
			drive(t, e, 2)
			now := time.Now().Add(2 * nativeMergeTimeout)
			e.now = func() time.Time { return now }
			drive(t, e, 1)
			prior := m.latestStatus(1)
			if prior.Status != "error" || e.mergeStrikes[1].Count != 1 {
				t.Fatal("missing first timeout", m.statuses)
			}

			// The next fresh test produces the same staging SHA. Stop after
			// saving the new intent but before publishing its success.
			f.at = nil
			m.failStatusState, m.failStatusCount = "success", 1
			drive(t, e, 1)
			if err := e.Reconcile(t.Context()); err == nil || f.at == nil || len(m.staged) != 2 {
				t.Fatal("expected interrupted second release", err, m.statuses)
			}
			store.saved = f.at
			intent := f.at.Active[0]
			if prior.TargetURL != e.commitURL(intent.StagingSHA) || intent.ReleasedAt.IsZero() || intent.ReleasedPR != 0 {
				t.Fatal("expected matching stage and unreleased intent")
			}
			switch age {
			case "same second":
				prior.CreatedAt = intent.ReleasedAt.Truncate(time.Second)
			case "unknown":
				prior.CreatedAt = time.Time{}
			}
			m.prStatuses[m.prs[1].Head.Sha][0] = prior
			e = New(cfg, f, st)
			now = now.Add(2 * nativeMergeTimeout)
			e.now = func() time.Time { return now }
			drive(t, e, 1)
			if m.bounced[1] || e.mergeStrikes[1].Count != 1 || isRejection(m.latestStatus(1)) {
				t.Fatalf("counted the first timeout twice: %v %v", e.mergeStrikes, m.statuses)
			}
			if (m.latestStatus(1).Status == "success") != (age == "older") {
				t.Fatalf("only a clearly older revocation permits release: %v", m.statuses)
			}
		})
	}
}
