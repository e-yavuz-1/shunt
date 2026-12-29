package engine

import (
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestDetachedReleaseScan(t *testing.T) {
	for _, mode := range []string{"moved", "closed", "retargeted", "shared", "foreign", "unavailable"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			cfg := traceEngine(m, 4).cfg
			cfg.Policy.RejectBouncedHeads, cfg.Policy.VerifyMergeTrees = true, true
			f, st := treeForge{m}, &treeStager{mock: m}
			drive(t, New(cfg, f, st), 2)
			sha := m.prs[1].Head.Sha
			if m.nativePending[1] == "" || m.latestStatus(1).Status != "success" {
				t.Fatal("expected a pending native merge")
			}
			want := "error"
			switch mode {
			case "closed":
				m.prs[1].State = "closed"
			case "retargeted":
				m.prs[1].Base.Ref = "other"
			default:
				m.prs[1].Head.Sha = "replacement"
			}
			if mode == "shared" || mode == "foreign" {
				m.addPR(2)
				m.prs[2].Head.Sha, m.prs[2].Base.Ref = sha, "other"
				want = "pending"
				if mode == "foreign" {
					m.prStatuses[sha][0].TargetURL += "/other"
					want = "success"
				}
			}
			if mode == "unavailable" {
				m.listErr, want = forge.ErrUnavailable, "success"
			}
			m.listCalls = 0
			err := New(cfg, f, st).loadCheckpoint(t.Context())
			if (err != nil) != (mode == "unavailable") || m.listCalls != 1 || m.prStatuses[sha][0].Status != want || len(m.prStatuses["replacement"]) != 0 {
				t.Fatalf("scans=%d old=%v new=%v err=%v", m.listCalls, m.prStatuses[sha], m.prStatuses["replacement"], err)
			}
		})
	}
}
