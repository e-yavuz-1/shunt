package engine

import (
	"errors"
	"slices"
	"testing"
	"time"
)

func TestRejectionRetry(t *testing.T) {
	for _, mode := range []string{"merged", "withdrawn", "replaced", "missing", "new grant", "unchanged"} {
		t.Run(mode, func(t *testing.T) {
			m := &flakyCancel{newMock(-1, 1, 2), errors.New("cancel unavailable")}
			e := New(Config{Base: "main", StatusCtx: "merge-queue"}, m, m)
			now := time.Now()
			e.now = func() time.Time { return now }
			e.mergeStrikes["head-1"] = mergeStrikeCap - 1
			drive(e, 2)
			now = now.Add(nativeMergeTimeout + time.Second)
			if err := e.Reconcile(t.Context()); !errors.Is(err, m.err) {
				t.Fatalf("expected cancellation failure, got %v", err)
			}
			m.err = nil
			switch mode {
			case "merged":
				m.advanceNative()
			case "withdrawn":
				m.automerge[1], m.scheduleLive[1] = false, false
				m.automergeAt[1] = m.nextEventTime()
			case "replaced":
				m.automergeAt[1] = m.nextEventTime()
			case "new grant":
				grant := m.latestStatus[1]
				grant.Status, grant.Description = "success", landingSuccessDescription
				grant.TargetURL = e.commitURL("new-stage")
				grant.ID++
				grant.CreatedAt = now
				m.latestStatus[1] = grant
			case "missing":
				m.scheduleLive[1] = false
			}
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
			if m.bounced[2] || !m.scheduleLive[2] {
				t.Fatal("PR 2 inherited PR 1's rejection")
			}
			if mode == "merged" && m.nativePending[2] == "" {
				t.Fatal("PR 2 did not advance after PR 1 merged")
			}
			if mode == "new grant" && (!m.scheduleLive[1] || m.latestStatus[1].Status != "success" || slices.Contains(m.calls, "cancel:1")) {
				t.Fatal("retried cancellation after a new grant")
			}
			if m.bounced[1] != (mode == "unchanged") {
				t.Fatalf("unexpected bounce result for PR 1: %v", m.bounced[1])
			}
			if (mode == "withdrawn" || mode == "replaced") && slices.Contains(m.calls, "cancel:1") {
				t.Fatal("retried cancellation against a different schedule")
			}
		})
	}
}

func TestGateRetryPreservesReplacementSchedule(t *testing.T) {
	m := &flakyCancel{newMock(1, 1), errors.New("cancel unavailable")}
	e := New(Config{Base: "main", StatusCtx: "merge-queue"}, m, m)
	drive(e, 1)
	if err := e.Reconcile(t.Context()); !errors.Is(err, m.err) {
		t.Fatalf("expected cancellation error: %v", err)
	}
	m.err = nil
	m.automergeAt[1] = m.nextEventTime()
	if err := e.Reconcile(t.Context()); err != nil || !m.scheduleLive[1] || m.bounced[1] {
		t.Fatalf("replacement schedule lost: %v %v", err, m.calls)
	}
}

func TestRescheduleDuringTimeout(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "merge-queue"}, m, m)
	now := time.Now()
	e.now = func() time.Time { return now }
	e.mergeStrikes["head-1"] = mergeStrikeCap - 1
	for range 2 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	now = now.Add(nativeMergeTimeout + time.Second)
	m.beforeAutomergeState = func(int) {
		if m.latestStatus[1].Status == "error" {
			m.automergeAt[1] = m.nextEventTime()
			m.beforeAutomergeState = nil
		}
	}
	if err := e.Reconcile(t.Context()); err != nil || m.beforeAutomergeState != nil || !m.scheduleLive[1] || m.bounced[1] {
		t.Fatalf("replacement schedule lost during timeout: %v %v", err, m.calls)
	}
}
