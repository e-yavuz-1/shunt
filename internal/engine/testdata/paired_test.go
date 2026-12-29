package engine

import (
	"context"
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
)

// Keep the cost of each scan fixed so runner-to-runner differences in
// provider response time do not hide the cost of the local Git reads.
type fixedScan struct{ *mock }

func (f fixedScan) ListOpenPRs(ctx context.Context, owner, repo, base string) ([]forge.PullRequest, error) {
	time.Sleep(50 * time.Millisecond)
	return f.mock.ListOpenPRs(ctx, owner, repo, base)
}

func TestPairedLanding(t *testing.T) {
	configureBurnInGitEnv(t)
	dir := initBurnInRepo(t)
	base := gitOutput(t, dir, "rev-parse", "HEAD")
	blob := gitOutput(t, dir, "rev-parse", "HEAD:README.md")
	m := newMock(-1)
	m.branchHead = base
	for i := 1; i <= 150; i++ {
		m.addPR(i)
		m.automerge[i], m.scheduleLive[i] = i <= 49, i <= 49
	}
	a := &activeBatch{runID: "batch", stagingBranch: "stage/run", outcome: "success", testedTrees: map[int]string{}}
	tips := []string{base}
	for n := 1; n <= 49; n++ {
		git(t, dir, "update-index", "--add", "--cacheinfo", "100644", blob, fmt.Sprint("change-", n))
		tree := gitOutput(t, dir, "write-tree")
		head := gitOutput(t, dir, "commit-tree", tree, "-p", base, "-m", fmt.Sprint("head ", n))
		m.prs[n].Head.Sha = head
		a.prs = append(a.prs, *m.prs[n])
		tip := gitOutput(t, dir, "commit-tree", tree, "-p", tips[n-1], "-p", head, "-m", fmt.Sprint("merge ", n))
		tips = append(tips, tip)
		a.testedTrees[n] = tree
	}
	git(t, dir, "update-ref", "refs/heads/main", tips[49])
	a.stagingSHA = tips[49]
	m.beforeGetPR = func(n int) {
		if m.nativePending[n] != "" {
			m.advanceNative()
			m.prs[n].MergeCommitSHA, m.branchHead = tips[n], tips[n]
		}
	}
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage",
		Policy: Policy{RejectBouncedHeads: true, VerifyMergeTrees: true}},
		fixedScan{m}, gitops.NewStager("file://"+dir, "", "", "", ""))
	e.active, e.rootAnchor[a.runID] = []*activeBatch{a}, base
	want := numbersOf(a.prs)
	start := time.Now()
	ok, n, err := e.land(t.Context(), a.runID, a, releaseChecks{freshGate: true})
	elapsed := time.Since(start)
	if err != nil || !ok || n != 49 || !slices.Equal(want, m.merged) || m.branchHead != tips[49] || m.listCalls != 98 || e.treeHold != "" {
		t.Fatalf("ok=%v merged=%d order=%v scans=%d hold=%q err=%v", ok, n, m.merged, m.listCalls, e.treeHold, err)
	}
	t.Logf("paired merges=%d scans=%d us=%d", n, m.listCalls, elapsed.Microseconds())
}
