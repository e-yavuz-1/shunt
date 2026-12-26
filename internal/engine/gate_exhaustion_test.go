package engine

import (
	"bytes"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"
)

func TestUnexpectedMergeParentEvent(t *testing.T) {
	e, m := readyPrefix()
	var logs bytes.Buffer
	e.logger = slog.New(slog.NewTextHandler(&logs, nil))
	m.beforeNative = func(int) { m.branchHead = "external" }
	if _, err := e.finalizeReadyTree(t.Context()); err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{"level=ERROR", "event=merge_parent_mismatch", "pr=1", "expected_parent=anchor-main", "actual_parent=external", "merge_sha=merge-1"} {
		if !strings.Contains(logs.String(), field) {
			t.Fatalf("missing %s: %s", field, logs.String())
		}
	}
}

func TestSharedHeadAdmissionEvent(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	m.prs[2].Base.Ref = "other"
	e, _, _ := holdEngine(t, 0, m)
	var logs bytes.Buffer
	e.logger = slog.New(slog.NewTextHandler(&logs, nil))
	if err := e.Reconcile(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(m.staged) != 0 || !strings.Contains(logs.String(), "event=pr_blocked pr=1 head_sha=head-1 reason=shared_head") || strings.Contains(logs.String(), "pr=2") {
		t.Fatalf("shared head admission: %v %s", m.staged, logs.String())
	}
}

func TestCancelledGateWaitsForOperatorRerun(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.runStatus = "cancelled"
	e := New(Config{Base: "main", StagingBranch: "stage", Policy: Policy{RequeueCancelled: true}}, m, m)
	for range 12 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if len(m.bounced) != 0 || len(m.staged) != 1+missingGateMaxRetries || len(e.active) != 1 || e.active[0].phase != "gate_exhausted" {
		t.Fatalf("staged=%v bounced=%v active=%v", m.staged, m.bounced, e.active)
	}
	m.runStatus = "success"
	for range 5 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		m.advanceNative()
	}
	if len(m.merged) != 2 || len(m.staged) != 1+missingGateMaxRetries {
		t.Fatalf("merged=%v staged=%v", m.merged, m.staged)
	}
}

func TestGateDeadlineExhaustionSurvivesRestart(t *testing.T) {
	m := newMock(-1, 1, 2)
	m.runStatusErr = errors.New("cannot read gate")
	cfg := Config{Owner: "o", Repo: "r", Base: "main", StatusCtx: "queue", StagingBranch: "stage", GateTimeout: time.Minute, Checkpoint: &memoryCheckpointStore{}}
	now := time.Now()
	var e *Engine
	for range 12 {
		e = New(cfg, m, m)
		e.now = func() time.Time { return now }
		if err := e.Reconcile(t.Context()); err != nil && !errors.Is(err, m.runStatusErr) {
			t.Fatal(err)
		}
		now = now.Add(time.Hour)
	}
	if len(m.bounced) != 0 || len(m.staged) != 1+missingGateMaxRetries || len(e.active) != 1 || e.active[0].phase != "gate_exhausted" {
		t.Fatalf("staged=%v bounced=%v active=%v", m.staged, m.bounced, e.active)
	}
	e = New(cfg, m, m)
	if err := e.loadCheckpoint(t.Context()); err != nil || len(e.active) != 1 || e.active[0].phase != "gate_exhausted" {
		t.Fatalf("lost exhaustion on restore: %v %v", e.active, err)
	}
}

func TestExhaustedGateHoldsBatch(t *testing.T) {
	for _, status := range []string{"missing", "cancelled"} {
		t.Run(status, func(t *testing.T) {
			m := newMock(-1, 1, 2)
			m.runStatusSet = true
			if status == "cancelled" {
				m.runStatus = status
			}
			e, store, q := holdEngine(t, 0, m)
			e.cfg.Checkpoint = &memoryCheckpointStore{}
			now := time.Now()
			for range 12 {
				e = New(e.cfg, m, m)
				e.now = func() time.Time { return now }
				if err := e.Reconcile(t.Context()); err != nil {
					t.Fatal(err)
				}
				now = now.Add(time.Hour)
			}
			state, err := store.ReadOwned(q)
			if err != nil || len(m.bounced) != 0 || len(m.staged) != 1+missingGateMaxRetries || len(state.Holds) != 1 {
				t.Fatalf("staged=%v bounced=%v holds=%v err=%v", m.staged, m.bounced, state.Holds, err)
			}
			for n, pr := range m.prs {
				if !m.automerge[n] || !state.Match(n, pr.Head.Sha).Held || state.Match(n, "replacement").Held {
					t.Fatalf("hold did not preserve scheduled head of PR %d", n)
				}
			}
		})
	}
}
