package engine

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/hold"
)

func TestReleaseReadsSiblingsOnce(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	e, _, _ := holdEngine(t, 0, m)
	drive(e, 1)
	reads := 0
	m.beforeGetPR = func(n int) {
		if n != 1 && m.latestStatus[1].Description == landingClaimDescription {
			reads++
		}
	}
	drive(e, 1)
	if !m.prs[1].Merged || reads != 0 {
		t.Fatalf("merged=%v, duplicate sibling reads=%d", m.merged, reads)
	}
}

func TestRecheckSharedHeadBetweenReleases(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	drive(e, 2)
	if !m.prs[1].Merged {
		t.Fatal("first merge missing")
	}
	m.beforeAutomergeState = func(n int) {
		if n == 2 && m.latestStatus[2].Description == landingClaimDescription {
			m.addPR(3)
			m.prs[3].Base.Ref = "other"
			m.prs[3].Head.Sha = m.prs[2].Head.Sha
		}
	}
	drive(e, 1)
	if m.prs[3] == nil || m.prs[2].Merged || m.nativePending[2] != "" {
		t.Fatalf("late shared head: %v", m.statuses)
	}
}

func TestRefreshHeadAfterSiblingLookup(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	drive(e, 1)
	m.beforeAutomergeState = func(n int) {
		if n == 1 && m.latestStatus[1].Description == landingClaimDescription {
			m.prs[2].State = "closed"
		}
	}
	m.beforeGetPR = func(n int) {
		if n == 2 && m.prs[2].State == "closed" {
			m.addPR(3)
			m.prs[3].Head.Sha = m.prs[1].Head.Sha
		}
	}
	drive(e, 1)
	if m.prs[3] == nil || m.prs[1].Merged || m.nativePending[1] != "" {
		t.Fatalf("shared head during lookup: %v", m.statuses)
	}
}

func TestQueueCommentScans(t *testing.T) {
	m := newMock(-1)
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.QueueComments = true
	e.cfg.BatchLinger, e.cfg.BatchTarget = time.Minute, 3
	check := func(want int) {
		t.Helper()
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if m.listCalls != want {
			t.Errorf("list calls = %d, want %d", m.listCalls, want)
		}
	}
	check(1)
	m.addPR(1)
	check(2)
	if !strings.Contains(e.queueComments[1], "linger") {
		t.Fatal(m.queueComments)
	}
	m.addPR(2)
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	check(3)
	if !strings.Contains(strings.Join(m.queueComments[1], ""), "not currently queued") {
		t.Fatal(m.queueComments)
	}
	m.listErr = errors.New("offline")
	if err := e.Reconcile(t.Context()); err == nil || m.listCalls != 4 {
		t.Fatalf("failed admission: err=%v calls=%d", err, m.listCalls)
	}
}

func TestSharedHeadHoldBeforeRelease(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	drive(e, 1)
	m.addPR(2)
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	if _, err := s.Apply(q, "operator", hold.Command{Action: "hold", ID: "pause", Scope: "pr", PR: 2, Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	drive(e, 3)
	if strings.Contains(strings.Join(m.statuses, ","), "head-1:success") {
		t.Fatalf("released a held head: %v", m.statuses)
	}
	m.prs[2].Head.Sha = "new"
	drive(e, 5)
	if !m.prs[1].Merged || m.prs[2].Merged {
		t.Fatal(m.merged)
	}
}

func TestSharedHeadDoesNotBlockOtherHeads(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	m.prs[2].Base.Ref = "other"
	e, _, _ := holdEngine(t, 0, m)
	e.cfg.Reports = &Reports{}
	drive(e, 1)
	rows, err := e.cfg.Reports.Explain(t.Context(), e.metricLabels())
	if err != nil || len(rows) != 2 {
		t.Fatal(rows, err)
	}
	for _, row := range rows {
		if row.PR == 1 && (row.Eligible || row.Code != "shared_head") {
			t.Fatal(row)
		}
	}
	drive(e, 4)
	if !m.prs[3].Merged || len(m.merged) != 1 {
		t.Fatal(m.merged)
	}
}
