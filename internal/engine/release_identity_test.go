package engine

import (
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

func TestReleaseFollowsTestedPR(t *testing.T) {
	for _, mode := range []string{"moved", "shared", "merged", "restart", "rescheduled", "late", "revoked", "foreign"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			cfg := Config{Base: "main", StatusCtx: "queue", Owner: "o", Repo: "r", StagingBranch: "mq/main/staging", Checkpoint: &memoryCheckpointStore{}, Policy: Policy{RejectBouncedHeads: true}}
			e := New(cfg, m, m)
			now := time.Now()
			e.now = func() time.Time { return now }
			for range 2 {
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if m.latestStatus(1).Status != "success" {
				t.Fatal("missing release")
			}
			if mode == "rescheduled" || mode == "late" || mode == "revoked" {
				e.mergeStrikes[1] = mergeStrike{SHA: "head-1", Count: mergeStrikeCap - 1}
				now = now.Add(nativeMergeTimeout + time.Second)
				reads := 0
				m.beforeAutomergeState = func(int) {
					reads++
					if mode == "rescheduled" && reads == 1 || mode == "late" && reads == 2 || mode == "revoked" && reads == 3 {
						m.automergeAt[1] = m.nextEventTime()
					}
				}
			} else {
				m.addPR(2)
				m.prs[2].Base.Ref = "other"
				m.prs[2].Head.Sha = "head-1"
				if mode == "merged" {
					m.prs[1].Merged = true
					m.prs[1].State = "closed"
				} else if mode != "shared" {
					m.prs[1].Head.Sha = "new"
				}
				if mode == "restart" {
					e = New(cfg, m, m)
				}
				if mode == "foreign" {
					status := m.latestStatus(2)
					status.TargetURL = "another-attempt"
					m.prStatuses[m.prs[2].Head.Sha] = []forge.CommitStatus{status}
				}
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if mode == "rescheduled" || mode == "late" || mode == "revoked" {
				if !m.scheduleLive[1] || m.latestStatus(1).Status == "success" {
					t.Fatal("cancelled a replacement schedule")
				}
			} else if (m.latestStatus(2).Status == "success") != (mode == "foreign") {
				t.Fatalf("unexpected inherited status: %+v", m.latestStatus(2))
			}
		})
	}
}

func TestReplacementBeforeGateFailure(t *testing.T) {
	m := newMock(1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
	drive(t, e, 1)
	m.automergeAt[1] = m.nextEventTime()
	if err := e.Reconcile(t.Context()); err != nil || !m.scheduleLive[1] {
		t.Fatalf("replacement cancelled: %v %v", m.calls, err)
	}
}
