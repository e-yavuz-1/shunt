package engine

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/hold"
)

func TestBoundaryManual(t *testing.T) {
	for _, mode := range []string{"bisect", "hold"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			m.runStatus = "running"
			e, s, q := holdEngine(t, 0, m)
			e.cfg.BatchLinger = time.Hour
			s.RunNowFailure = mode
			s.Allowed = func(context.Context, hold.Queue, string) bool { return true }
			other := q
			other.Repo = "other"
			if mode == "bisect" {
				s.MaxTests = 1
				if ok, err := s.Capacity(other, "busy", "", map[string]bool{}, time.Now()); !ok || err != nil {
					t.Fatal("reservation", err)
				}
			}
			drive(e, 1)
			c := hold.Command{ID: "now", Action: "run_now", Scope: "queue", Window: s.Window(q).ID, Reason: "review"}
			if _, err := s.Apply(q, "operator", c); err != nil {
				t.Fatal(err)
			}
			drive(e, 1)
			r, err := s.Receipt(q, "operator", c)
			if err != nil || r.Members[1] != m.prs[1].Head.Sha {
				t.Fatal("missing receipt", err, r)
			}
			if mode == "bisect" {
				if len(m.staged) != 0 || len(e.pending) == 0 { t.Fatal("not pending") }
				m.prs[1].Head.Sha = "replacement"
				m.automergeAt[1] = time.Now()
				if _, err := s.Capacity(other, "", "", map[string]bool{}, time.Now()); err != nil { t.Fatal(err) }
				drive(e, 1)
				if len(m.staged) != 0 { t.Fatalf("accelerated replacement: %v", m.staged) }
			} else {
				if len(m.staged) != 1 { t.Fatal("expected active attempt") }
				drive(New(e.cfg, m, m), 1)
				if len(m.staged) != 1 { t.Fatalf("manual restart repeated work: %v", m.staged) }
			}
		})
	}
}

func TestBoundaryRelease(t *testing.T) {
	for _, mode := range []string{"withdrawn", "replaced", "shared"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			cfg := traceEngine(m, 4).cfg
			_, cfg.Policy.Holds, _ = holdEngine(t, 0, m)
			cfg.Policy.VerifyMergeTrees = true
			f := treeForge{m}
			st := &treeStager{mock: m}
			e := New(cfg, f, st)
			drive(e, 2)
			if m.nativePending[1] == "" || m.latestStatus[1].Status != "success" { t.Fatal("not released") }
			if mode == "withdrawn" {
				m.automerge[1], m.scheduleLive[1] = false, false
				e = New(cfg, f, st)
				if err := e.Reconcile(t.Context()); err != nil { t.Fatal(err) }
				if m.latestStatus[1].Status == "success" { t.Fatalf("success survived withdrawal, active=%d",len(e.active)) }
				return
			}
			if mode == "shared" {
				m.addPR(3)
				m.prs[3].Base.Ref = "other"
				m.prs[3].Head.Sha = m.prs[1].Head.Sha
			} else {
				status := m.latestStatus[1]
				status.TargetURL += "/other"
				m.latestStatus[1] = status
			}
			e.now = func() time.Time { return time.Now().Add(2*nativeMergeTimeout) }
			drive(e, 1)
			if m.latestStatus[1].Status != "success" { t.Fatalf("overwrote status: %v", m.statuses) }
		})
	}
}

type siblingBusy struct{ *mock }
func (siblingBusy) StageBusy(context.Context, string, string, string, string) (bool,error) { return true,nil }

func TestBoundarySibling(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, _ := holdEngine(t, 0, m)
	s.MaxTests = 1
	e.fc = siblingBusy{m}
	m.runStatus = "cancelled"
	drive(e, 2)
	m.runStatus = "running"
	drive(e, 1)
	if len(m.staged) != 1 { t.Fatalf("started replacement with live sibling: %v",m.staged) }
}

func TestBoundaryHistory(t *testing.T) {
	m:=newMock(1,1,2)
	e := traceEngine(m, 8)
	e.cfg.BisectFanout = 2
	e.trees["run"] = &bisectionTree{results: map[string]string{}, gateSHAs: map[string]string{}}
	e.enqueue([]int{1}, []int{2})
	e.markLineage("run", "r", e.pending...)
	e.history.plan("root", "split", 2, e.pending[1])
	drive(e, 1)
	if len(e.history.Attempts) != 2 {
		t.Fatal(e.history.Attempts)
	}
	first := e.history.Attempts[1]
	drive(e, 12)
	a:=e.history.find(first.ID)
	if a==nil || a.Decision!="superseded" { t.Errorf("discarded attempt=%+v",a) }
}
