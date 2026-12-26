package engine

import (
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestUndatedForeignSuccessCannotCreditManualMerge(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := traceEngine(m, 4)
	drive(t, e, 1)
	a := e.active[0]
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{{Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: e.commitURL("other")}}
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if a.releasedPR != 0 {
		t.Error("timeout tracking claimed another staging attempt's delivery")
	}
	pr := *m.prs[1]
	pr.Merged, pr.MergeCommitSHA, pr.MergeParentSHA = true, "manual", "base"
	e.rootAnchor[a.runID] = pr.MergeParentSHA
	if ok, err := e.confirmMerge(t.Context(), a.runID, a, pr); err != nil || ok {
		t.Fatalf("manual merge credited to this attempt: ok=%v err=%v", ok, err)
	}
}

func TestRetargetAfterRelease(t *testing.T) {
	for _, restart := range []bool{false, true} {
		m := newMock(-1, 1)
		cfg := traceEngine(m, 4).cfg
		e := New(cfg, treeForge{m}, m)
		drive(t, e, 2)
		if m.nativePending[1] == "" {
			t.Fatal("expected pending delivery")
		}
		m.prs[1].Base.Ref = "other"
		if restart {
			e = New(cfg, treeForge{m}, m)
		}
		if err := e.Reconcile(t.Context()); err != nil || m.latestStatus(1).Status != "error" {
			t.Errorf("restart=%t retarget retained success: %v %v", restart, m.statuses, err)
		}
	}
}

func TestVerifiedReleasePreservesForeignSuccess(t *testing.T) {
	m := newMock(-1, 1)
	e := traceEngine(m, 4)
	e.cfg.Policy.VerifyMergeTrees = true
	e.st = &treeStager{mock: m}
	drive(t, e, 1)
	other := forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: e.commitURL("other"), CreatedAt: e.now()}
	m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{other}
	if err := e.Reconcile(t.Context()); err != nil || m.latestStatus(1).TargetURL != other.TargetURL || len(m.nativePending) != 0 {
		t.Fatalf("replaced another staging decision: %v %v", m.statuses, err)
	}
}

func TestSharedRejectedHeadDoesNotStarveQueue(t *testing.T) {
	for _, policy := range []Policy{{ExternalMerger: true}, {RejectBouncedHeads: true}} {
		m := newMock(1, 1, 2, 3)
		m.prs[2].Base.Ref, m.prs[2].Head.Sha = "other", m.prs[1].Head.Sha
		e := traceEngine(m, 4)
		e.cfg.MaxBatch, e.cfg.Policy = 1, policy
		drive(t, e, 5)
		if len(m.staged) != 1 || m.staged[0][0] != 3 || !m.prs[3].Merged || !m.scheduleLive[1] {
			t.Errorf("external=%t staged=%v merged=%v schedules=%v", policy.ExternalMerger, m.staged, m.merged, m.scheduleLive)
		}
	}
}
