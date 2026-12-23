package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/gitops"
)

func TestFirstReleaseRechecksGateAfterClaim(t *testing.T) {
	for _, result := range []string{"running", "failure"} {
		m := newMock(-1, 1)
		e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue"}, m, m)
		m.beforeGetPR = func(int) {
			if m.latestStatus[1].Description == landingClaimDescription {
				m.runStatus = result
			}
		}
		drive(e, 2)
		if m.runStatus != result || strings.Contains(fmt.Sprint(m.statuses), "head-1:success") {
			t.Errorf("rerun=%s, statuses=%v", result, m.statuses)
		}
	}
}

type tipForge struct {
	*mock
	tip, parent string
}

func (f *tipForge) BranchSHA(context.Context, string, string, string) (string, error) {
	return f.tip, nil
}

func (f *tipForge) FirstParent(context.Context, string, string, string) (string, error) {
	return f.parent, nil
}

func TestLandingVerifiesTestedBase(t *testing.T) {
	for _, tc := range []struct {
		name, tip, parent string
		partial, release  bool
	}{
		{"unrelated advance", "new", "", false, false},
		{"unchanged", "tested", "", false, true},
		{"after first merge", "new", "tested", true, false},
		{"before first merge", "merged", "new", true, false},
		{"expected merge", "merged", "tested", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &tipForge{mock: newMock(-1, 1, 2), tip: "tested"}
			e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue"}, f, f)
			drive(e, 1)
			n := 1
			if tc.partial {
				drive(e, 1)
				f.advanceNative()
				if !f.prs[1].Merged {
					t.Fatal("first PR did not merge")
				}
				if err := json.Unmarshal([]byte(`{"merge_commit_sha":"merged"}`), f.prs[1]); err != nil {
					t.Fatal(err)
				}
				n = 2
			}
			f.tip, f.parent = tc.tip, tc.parent
			drive(e, 1)
			if (f.nativePending[n] != "") != tc.release {
				t.Fatalf("release=%t, statuses=%v", tc.release, f.statuses)
			}
		})
	}
}

func TestWithdrawDuringFinalGate(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue"}, m, m)
	m.beforeRunStatus = func(string) {
		if m.latestStatus[1].Description == landingClaimDescription {
			m.automerge[1], m.scheduleLive[1] = false, false
		}
	}
	drive(e, 2)
	if strings.Contains(fmt.Sprint(m.statuses), "head-1:success") {
		t.Fatal(m.statuses)
	}
}

type movedDuringBuild struct{ *tipForge }

func (f movedDuringBuild) BuildStaging(ctx context.Context, b, r string, refs []gitops.MergedRef) (string, int, error) {
	f.tip = "new"
	return f.mock.BuildStaging(ctx, b, r, refs)
}

func TestConflictOnOldBase(t *testing.T) {
	f := &tipForge{mock: newMock(-1, 1), tip: "old"}
	f.conflictPR, f.conflictFirst = 1, true
	e := New(Config{Base: "main", StagingBranch: "stage", StatusCtx: "queue"}, f, movedDuringBuild{f})
	drive(e, 1)
	if f.bounced[1] || !f.scheduleLive[1] || fmt.Sprint(e.pending) != "[[1]]" {
		t.Fatal(f.statuses, e.pending)
	}
	f.conflictFirst = false
	drive(e, 1)
	if len(e.active) != 1 {
		t.Fatal(e.pending)
	}
}
