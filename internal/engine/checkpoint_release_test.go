package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
)

type restartStager struct {
	*mock
	t *testing.T
}

func (s restartStager) BuildStaging(ctx context.Context, base, branch string, refs []gitops.MergedRef) (gitops.Staging, int, error) {
	if s.latestStatus[1].Status != "pending" || !s.scheduleLive[1] {
		s.t.Fatal("expected the old release to be withdrawn before restaging without cancelling the schedule")
	}
	stage, n, err := s.mock.BuildStaging(ctx, base, branch, refs)
	s.batchOf[stage.SHA+"-restart"] = s.batchOf[stage.SHA]
	stage.SHA += "-restart"
	return stage, n, err
}

func TestRestoreWithdrawnRelease(t *testing.T) {
	for _, mode := range []string{"cancelled", "closed", "foreign", "retry", "scheduled"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			store := &memoryCheckpointStore{}
			cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "mq/main/staging", Checkpoint: store}
			first := New(cfg, m, m)
			for range 2 {
				if err := first.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			status := m.latestStatus[1]
			if status.Status != "success" || store.saved == nil {
				t.Fatal("missing checkpointed release")
			}
			if mode == "closed" {
				m.prs[1].State = "closed"
			} else if mode != "scheduled" {
				m.automerge[1], m.scheduleLive[1] = false, false
				m.automergeAt[1] = m.nextEventTime()
			}
			if mode == "foreign" {
				status.TargetURL = "another-attempt"
				m.latestStatus[1] = status
			}
			e := New(cfg, m, m)
			if mode == "scheduled" {
				e = New(cfg, m, restartStager{m, t})
			}
			if mode == "retry" {
				m.failStatusState, m.failStatusCount = "pending", 1
				if err := e.Reconcile(t.Context()); err == nil || store.saved == nil || e.checkpointLoaded {
					t.Fatal("failed revocation lost the checkpoint")
				}
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if (m.latestStatus[1].Status == "success") != (mode == "foreign") {
				t.Fatalf("unexpected release after restart: %+v", m.latestStatus[1])
			}
			if mode == "scheduled" {
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
				if fresh := m.latestStatus[1]; fresh.Status != "success" || fresh.TargetURL == status.TargetURL {
					t.Fatalf("missing fresh grant: %+v", fresh)
				}
				m.advanceNative()
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
				if len(m.staged) != 2 || len(m.merged) != 1 || m.merged[0] != 1 {
					t.Fatalf("staged=%v merged=%v", m.staged, m.merged)
				}
			}
		})
	}
}

type missingOnRestore struct{ *mock }

func (f missingOnRestore) GetPR(context.Context, string, string, int) (forge.PullRequest, error) {
	return forge.PullRequest{}, forge.ErrNotFound
}

func TestRestoreMissingPRWithoutGrant(t *testing.T) {
	m := newMock(-1, 1)
	store := &memoryCheckpointStore{}
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage", Checkpoint: store}
	drive(New(cfg, m, m), 1)
	m.prs[1].State = "closed"
	e := New(cfg, missingOnRestore{m}, m)
	if err := e.Reconcile(t.Context()); err != nil || !store.deleted || len(e.active) != 0 {
		t.Fatalf("missing PR blocked restore: %v", err)
	}
}

type slowRestore struct{ *mock }

func (f slowRestore) LatestCommitStatus(ctx context.Context, owner, repo, sha, name string) (forge.CommitStatus, bool, error) {
	select {
	case <-ctx.Done():
		return forge.CommitStatus{}, false, ctx.Err()
	case <-time.After(20 * time.Millisecond):
		return f.mock.LatestCommitStatus(ctx, owner, repo, sha, name)
	}
}

func TestLeaseDuringCheckpointRestore(t *testing.T) {
	for _, lose := range []bool{false, true} {
		m := newMock(-1, 1, 2, 3, 4, 5, 6, 7, 8)
		store := &memoryCheckpointStore{}
		cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "mq/main/staging", Checkpoint: store}
		drive(New(cfg, m, m), 1)
		for i := 1; i <= 8; i++ {
			m.addPR(i + 8)
			m.prs[i+8].Head.Sha = m.prs[i].Head.Sha
		}
		lease := &scanLease{lose: lose}
		cfg.Lease, cfg.LeaseTTL = lease, 240*time.Millisecond
		e := New(cfg, slowRestore{m}, m)
		err := e.Reconcile(t.Context())
		if lease.calls < 2 {
			t.Fatalf("restore did not renew: %v", err)
		}
		if lose {
			if err == nil || e.checkpointLoaded || store.saved == nil || store.saves != 1 {
				t.Fatal("advanced checkpoint after losing lease")
			}
		} else if err != nil || !e.checkpointLoaded || !store.deleted {
			t.Fatalf("restore did not finish: %v", err)
		}
	}
}
