package engine

import (
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

func TestLateGrant(t *testing.T) {
	for _, mode := range []string{"cancelled", "failed", "failed external", "passed"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			e := New(Config{Base: "main", StatusCtx: "queue", MaxBatch: 1}, m, m)
			e.cfg.Policy.ExternalMerger = mode == "failed external"
			drive(t, e, 1)
			if len(m.staged) != 1 || m.staged[0][0] != 1 {
				t.Fatalf("first batch = %v", m.staged)
			}
			grant := forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: e.commitURL("other")}
			m.prStatuses[m.prs[1].Head.Sha] = []forge.CommitStatus{grant}
			switch mode {
			case "cancelled":
				m.automerge[1], m.scheduleLive[1] = false, false
			case "failed", "failed external":
				m.runStatus = "failure"
			}
			drive(t, e, 1)
			if m.latestStatus(1) != grant || m.bounced[1] || m.scheduleLive[1] != (mode != "cancelled") {
				t.Fatalf("changed another release: %v, schedules %v", m.statuses, m.scheduleLive)
			}
			m.runStatus = ""
			drive(t, e, 4)
			if !m.prs[2].Merged || m.latestStatus(1) != grant {
				t.Fatalf("staged %v, merged %v, statuses %v", m.staged, m.merged, m.statuses)
			}
		})
	}
}

func TestUnlinkedSuccessDuringGate(t *testing.T) {
	for _, moved := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		e := New(Config{Base: "main", StatusCtx: "queue", MaxBatch: 1}, m, m)
		drive(t, e, 1)
		old := m.prs[1].Head.Sha
		grant := forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription, CreatedAt: e.now()}
		m.prStatuses[old] = []forge.CommitStatus{grant}
		e.now = func() time.Time { return grant.CreatedAt.Add(time.Second) }
		if moved {
			m.beforeGetPR = func(n int) {
				if n == 1 && len(e.active) > 0 && e.active[0].outcome == "success" {
					m.beforeGetPR = nil
					m.prs[1].Head.Sha = "replacement"
				}
			}
		}
		drive(t, e, 6)
		if m.prStatuses[old][0] != grant || !m.prs[2].Merged || moved != m.prs[1].Merged {
			t.Errorf("moved=%t old=%v merged=%v writes=%v", moved, m.prStatuses[old], m.merged, m.statuses)
		}
	}
}

func TestUnlinkedSuccessWithoutOwnership(t *testing.T) {
	for _, restart := range []bool{false, true} {
		m := newMock(-1, 1, 2)
		m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"queue"}}
		e := traceEngine(m, 4)
		if !restart {
			e.cfg.Policy.builtInForge = true
			e.cfg.Checkpoint = nil
		}
		drive(t, e, 1)
		grant := forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription}
		if restart {
			// The checkpoint has the tested head but not the original schedule.
			grant.CreatedAt = e.now().Add(time.Second)
			m.automergeAt[1] = grant.CreatedAt.Add(2 * time.Second)
			e = New(e.cfg, m, m)
			e.now = func() time.Time { return grant.CreatedAt.Add(3 * time.Second) }
		} else {
			m.automerge[1], m.scheduleLive[1] = false, false
		}
		m.prStatuses["head-1"] = []forge.CommitStatus{grant}
		drive(t, e, 6)
		if m.latestStatus(1) != grant || !m.prs[2].Merged {
			t.Errorf("restart=%t merged=%v writes=%v", restart, m.merged, m.statuses)
		}
	}
}

func TestHeadChangeWithUnidentifiedGrant(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue"}, treeForge{m}, m)
	drive(t, e, 2)
	old := m.prs[1].Head.Sha
	grant := m.latestStatus(1)
	if grant.Status != "success" || grant.TargetURL == "" {
		t.Fatal("expected a release with a staging target")
	}
	m.prs[1].Head.Sha = "replacement"
	m.prStatuses[old][0].TargetURL = ""
	if err := e.Reconcile(t.Context()); err == nil || len(e.active) != 1 || len(m.statuses) != 1 {
		t.Fatalf("lost unidentified release: err=%v active=%d writes=%v", err, len(e.active), m.statuses)
	}
	m.prStatuses[old][0] = grant
	drive(t, e, 1)
	if m.prStatuses[old][0].Status != "error" || len(e.active) != 0 {
		t.Fatalf("failed to withdraw original release: %v", m.statuses)
	}
}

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
