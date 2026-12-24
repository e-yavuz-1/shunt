package engine

import (
	"testing"
	"time"
)

func TestRecoverStaleSuffix(t *testing.T) {
	for _, mode := range []string{"unsent", "replaced", "shared", "merged", "wrong parent"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			cfg := traceEngine(m, 4).cfg
			_, cfg.Policy.Holds, _ = holdEngine(t, 0, m)
			cfg.Policy.VerifyMergeTrees = true
			store := cfg.Checkpoint.(*memoryCheckpointStore)
			f := &releaseForge{treeForge: treeForge{m}, store: store}
			st := &treeStager{mock: m}
			drive(New(cfg, f, st), 2)
			if f.at == nil || m.nativePending[1] == "" {
				t.Fatal("missing release")
			}
			m.prs[2].Head.Sha = "changed"
			switch mode {
			case "unsent":
				store.saved = f.at
				delete(m.latestStatus, 1)
				delete(m.nativePending, 1)
			case "replaced":
				status := m.latestStatus[1]
				status.TargetURL += "/other"
				m.latestStatus[1] = status
			case "shared":
				m.addPR(3)
				m.prs[3].Base.Ref = "other"
				m.prs[3].Head.Sha = m.prs[1].Head.Sha
			default:
				store.saved = f.at
				m.advanceNative()
				if mode == "wrong parent" {
					m.prs[1].MergeParentSHA = "other"
				}
			}
			writes := len(m.statuses)
			e := New(cfg, f, st)
			e.now = func() time.Time { return time.Now().Add(2 * nativeMergeTimeout) }
			if err := e.loadCheckpoint(t.Context()); err != nil && mode != "shared" {
				t.Fatal(err)
			}
			if len(m.statuses) != writes {
				t.Fatal("overwrote unowned status", m.statuses)
			}
			if mode != "merged" && mode != "wrong parent" {
				return
			}
			if len(e.history.Attempts) != 1 {
				t.Fatal("missing original attempt")
			}
			members := e.history.Attempts[0].Members
			if mode == "merged" && (members[0].ReleasedAt.IsZero() || members[0].MergedAt.IsZero() || members[0].MergedSHA != m.prs[1].MergeCommitSHA) {
				t.Fatal("lost verified merge", members)
			}
			if mode == "wrong parent" && members[0].MergedSHA != "" || members[1].MergedSHA != "" {
				t.Fatal("unverified merge", members)
			}
		})
	}
}
