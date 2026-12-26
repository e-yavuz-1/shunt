package engine

import (
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

func TestRetryRejectionAfterTimeoutRevocation(t *testing.T) {
	for _, changed := range []bool{false, true} {
		m := newMock(-1, 1)
		cfg := Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", Policy: Policy{ExternalMerger: true}}
		e := New(cfg, m, m)
		prior := forge.CommitStatus{ID: 101, Context: "queue", Status: "error", Description: statusDescription("Merge did not complete"), TargetURL: e.commitURL("stage")}
		m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{prior}
		m.failStatusState, m.failStatusCount = "error", 1
		if !e.bounce(t.Context(), "run", 1, "head-1", "merge timed out twice", "error", prior.TargetURL) || len(e.pendingRejections) != 1 {
			t.Fatal("expected failed rejection")
		}
		snapshot := e.snapshot()
		e = New(cfg, m, m)
		if err := e.applySnapshot(t.Context(), snapshot); err != nil {
			t.Fatal(err)
		}
		if changed {
			prior.ID++
			m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{prior}
		}
		e.retryRejections(t.Context())
		if isRejection(m.latestStatus(1)) == changed || len(e.pendingRejections) != 0 {
			t.Fatalf("changed=%t status=%v pending=%v", changed, m.latestStatus(1), e.pendingRejections)
		}
	}
}

func TestUnownedSuccessDoesNotStarveLaterPR(t *testing.T) {
	m := newMock(-1, 1, 2)
	cfg := Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage", MaxBatch: 1}
	e := New(cfg, m, m)
	foreign := forge.CommitStatus{ID: 42, Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: e.commitURL("other"), CreatedAt: time.Now().Add(-2 * nativeMergeTimeout)}
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{foreign}
	drive(t, e, 9)
	if !m.prs[2].Merged || m.latestStatus(1) != foreign || len(m.staged) > 2 {
		t.Fatalf("unowned success caused starvation or repeat work: staged=%v merged=%v statuses=%v", m.staged, m.merged, m.statuses)
	}
	delete(m.prStatuses, m.prs[1].Head.Sha)
	drive(t, e, 4)
	if !m.prs[1].Merged {
		t.Fatal("replacement decision did not restore admission")
	}
}
