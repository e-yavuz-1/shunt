package engine

import (
	"bytes"
	"log/slog"
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestRestartWithoutReleaseEvidence(t *testing.T) {
	m := newMock(-1, 1)
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"queue"}}
	var logs bytes.Buffer
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Logger: slog.New(slog.NewTextHandler(&logs, nil))}
	start := func() *Engine {
		e := New(cfg, treeForge{m}, m)
		e.cfg.Policy.builtInForge = true
		return e
	}
	drive(t, start(), 2)
	grant := m.latestStatus(1)
	if !isLandingSuccess(grant) || m.nativePending[1] == "" {
		t.Fatal("expected pending release")
	}
	m.branchHead = "advanced"
	m.addPR(2)
	e := start()
	drive(t, e, 1)
	if len(m.staged) != 2 || len(m.staged[1]) != 1 || m.staged[1][0] != 2 || m.latestStatus(1) != grant ||
		!strings.Contains(logs.String(), "unverified_release") {
		t.Fatalf("unexpected admission: %v, %s", m.staged, logs.String())
	}
	e.cfg.Reports = &Reports{}
	e.publishReport()
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 2 || rows[1].Reason != unverifiedRelease || rows[1].Eligible || !strings.Contains(rows[1].Next, "new commit") {
		t.Errorf("missing safe recovery instructions: %v, %v", rows, err)
	}
	// The staged PR can switch to the outstanding head before requeue.
	m.prs[1].State = "closed"
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	prs, err := e.resolve(t.Context(), []int{2})
	if err != nil || len(prs) != 0 || m.latestStatus(2) != grant {
		t.Fatalf("unexpected requeue: %v, status=%v, err=%v", prs, m.latestStatus(2), err)
	}
	m.prs[2].Head.Sha = "fresh"
	if prs, err := e.resolve(t.Context(), []int{2}); err != nil || len(prs) != 1 {
		t.Fatalf("fresh head blocked: %v, %v", prs, err)
	}
}

func TestRebaseTipDoesNotProveDirectParent(t *testing.T) {
	e, m := readyPrefix()
	var logs bytes.Buffer
	e.logger = slog.New(slog.NewTextHandler(&logs, nil))
	m.beforeNative = func(int) { m.branchHead = "first-rebased-commit" }
	if _, err := e.finalizeReadyTree(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.merged) != 1 || !strings.Contains(logs.String(), "verification=unverified") {
		t.Fatalf("expected explicit unverified outcome: merged=%v logs=%s", m.merged, logs.String())
	}
	for _, tr := range e.Transitions() {
		if tr.Kind == "landed" {
			t.Fatal("credited an unverified rebase")
		}
	}
}
