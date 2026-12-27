package engine

import (
	"testing"
	"time"
)

func TestReleaseFollowsTestedPR(t *testing.T) {
	for _, mode := range []string{"moved", "retargeted", "retargeted-foreign", "shared", "merged", "restart", "rescheduled", "late", "foreign"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			cfg := Config{Base: "main", StatusCtx: "queue", Owner: "o", Repo: "r", StagingBranch: "mq/main/staging", Checkpoint: &memoryCheckpointStore{}}
			e := New(cfg, m, m)
			now := time.Now()
			e.now = func() time.Time { return now }
			for range 2 {
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
			}
			if m.latestStatus[1].Status != "success" {
				t.Fatal("missing release")
			}
			if mode == "rescheduled" || mode == "late" {
				e.mergeStrikes["head-1"] = mergeStrikeCap - 1
				now = now.Add(nativeMergeTimeout + time.Second)
				reads := 0
				m.beforeAutomergeState = func(int) {
					reads++
					if mode == "rescheduled" && reads == 1 || mode == "late" && reads == 2 {
						m.automergeAt[1] = m.nextEventTime()
					}
				}
			} else {
				m.addPR(2)
				m.prs[2].Base.Ref = "other"
				m.prs[2].Head.Sha = "head-1"
				m.latestStatus[2] = m.latestStatus[1]
				if mode == "merged" {
					m.prs[1].Merged = true
					m.prs[1].State = "closed"
				} else if mode != "shared" {
					m.prs[1].Head.Sha = "new"
				}
				if mode == "restart" {
					cfg.Checkpoint.(*memoryCheckpointStore).saved.Active[0].Outcome = ""
					e = New(cfg, m, m)
				}
				if mode == "retargeted" || mode == "retargeted-foreign" {
					m.prs[1].Base.Ref = "other"
					m.prs[2].State = "closed"
				}
				if mode == "foreign" || mode == "retargeted-foreign" {
					status := m.latestStatus[2]
					status.TargetURL = "another-attempt"
					m.latestStatus[2] = status
				}
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if mode == "rescheduled" || mode == "late" {
				if !m.scheduleLive[1] || m.bounced[1] || m.latestStatus[1].Status == "success" {
					t.Fatal("cancelled a replacement schedule")
				}
			} else if (m.latestStatus[2].Status == "success") != (mode == "foreign" || mode == "retargeted-foreign") {
				t.Fatalf("unexpected inherited status: %+v", m.latestStatus[2])
			}
		})
	}
}

func TestReplacementBeforeGateFailure(t *testing.T) {
	m := newMock(1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
	drive(e, 1)
	m.automergeAt[1] = m.nextEventTime()
	if err := e.Reconcile(t.Context()); err != nil || !m.scheduleLive[1] || m.bounced[1] {
		t.Fatalf("replacement cancelled: %v %v", m.calls, err)
	}
}
