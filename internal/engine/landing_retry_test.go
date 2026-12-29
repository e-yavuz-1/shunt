package engine

import (
	"context"
	"fmt"
	"log/slog"
	"strings"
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

type deferredStatus struct{ *mock }

func (f deferredStatus) SetCommitStatus(ctx context.Context, owner, repo, sha, name, state, desc, target string) error {
	if err := f.mock.SetCommitStatus(ctx, owner, repo, sha, name, state, desc, target); err != nil {
		return fmt.Errorf("private-driver-output: %w", forge.ErrUnavailable)
	}
	return nil
}

func TestDeferredReleaseDiagnostic(t *testing.T) {
	for _, mode := range []string{"release", "push", "retarget", "cancel", "shared"} {
		t.Run(mode, func(t *testing.T) {
			var logs strings.Builder
			m := newMock(-1, 1)
			e := New(Config{Base: "main", StatusCtx: "queue", Logger: slog.New(slog.NewTextHandler(&logs, nil))}, deferredStatus{m}, m)
			drive(t, e, 1)
			state, event, operation := "success", "merge_release_failed", "release"
			if mode != "release" {
				drive(t, e, 1)
				state, event, operation = "error", "merge_recovery_failed", "revoke"
				switch mode {
				case "push":
					m.prs[1].Head.Sha = "new"
				case "retarget":
					m.prs[1].Base.Ref = "other"
				case "cancel":
					m.automerge[1] = false
				case "shared":
					m.addPR(2)
					m.prs[2].Head.Sha = "head-1"
					e.cfg.Policy.builtInForge = true
					state = "pending"
				}
			}
			logs.Reset()
			m.failStatusState, m.failStatusCount = state, 1
			drive(t, e, 1)
			if m.failStatusCount != 0 || len(e.active) != 1 {
				t.Fatalf("expected a deferred write: %v", m.statuses)
			}
			var line string
			for entry := range strings.SplitSeq(logs.String(), "\n") {
				if strings.Contains(entry, "event="+event) {
					line = entry
				}
			}
			for _, field := range []string{"operation=" + operation, "pr=1", "head_sha=head-1", "staging_sha=" + e.active[0].stagingSHA, "error="} {
				if !strings.Contains(line, field) || strings.Contains(logs.String(), "private-driver-output") {
					t.Fatalf("expected safe diagnostic with %s, got %s", field, logs.String())
				}
			}
		})
	}
}
