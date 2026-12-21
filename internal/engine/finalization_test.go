package engine

import (
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

// The second leaf passed with both PRs from the first leaf in its baseline.
func readyPrefix() (*Engine, *mock) {
	m := newMock(-1, 1, 2, 3)
	m.beforeGetPR = func(int) { m.advanceNative() }
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "merge-queue", StagingBranch: "staging"}, m, m)
	e.rootAnchor["run"] = "anchor-main"
	e.trees["run"] = &bisectionTree{held: []heldLeaf{
		{outcome: "success", batch: &activeBatch{runID: "run", prs: []forge.PullRequest{*m.prs[1], *m.prs[2]}}},
		{outcome: "success", batch: &activeBatch{runID: "run", prs: []forge.PullRequest{*m.prs[3]}}},
	}}
	return e, m
}

func TestFinalizationRetestsDependentLeaf(t *testing.T) {
	for _, scenario := range []string{"approval withdrawn", "base advanced", "different head merged"} {
		t.Run(scenario, func(t *testing.T) {
			e, m := readyPrefix()
			switch scenario {
			case "approval withdrawn":
				m.protection.RequiredApprovals = 1
				for _, n := range []int{1, 3} {
					m.reviews[n] = []forge.Review{{State: "APPROVED", Official: true}}
				}
			case "different head merged":
				m.prs[2].Head.Sha = "replacement"
				m.prs[2].Merged = true
				m.prs[2].State = "closed"
			}
			if _, err := e.finalizeReadyTree(t.Context()); err != nil {
				t.Fatal(err)
			}
			if !m.prs[1].Merged {
				t.Fatal("first PR did not land")
			}
			if scenario == "base advanced" {
				if !m.prs[2].Merged {
					t.Fatal("second PR did not land")
				}
				m.branchHead = "unrelated-commit"
			}
			if _, err := e.finalizeReadyTree(t.Context()); err != nil {
				t.Fatal(err)
			}
			if m.latestStatus[3].Status == "success" {
				t.Fatal("released PR 3 using a stale baseline")
			}
			for _, group := range e.pending {
				for _, n := range group {
					if n == 3 {
						return
					}
				}
			}
			t.Fatal("PR 3 was not queued for a fresh test")
		})
	}
}

func TestFinalizationVerifiesNativeMergeParent(t *testing.T) {
	e, m := readyPrefix()
	m.beforeNative = func(n int) {
		if n == 1 {
			m.branchHead = "external-commit"
		}
	}
	if _, err := e.finalizeReadyTree(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !m.prs[1].Merged || m.latestStatus[2].Status == "success" || len(e.trees) != 0 {
		t.Fatalf("unexpected merge parent did not stop finalization: %v", m.statuses)
	}
}

func TestFinalizationContinuesAfterVerifiedMerges(t *testing.T) {
	e, m := readyPrefix()
	for range 2 {
		if _, err := e.finalizeReadyTree(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if !m.prs[3].Merged || len(e.pending) != 0 {
		t.Fatalf("merged %v, pending %v", m.merged, e.pending)
	}
}
