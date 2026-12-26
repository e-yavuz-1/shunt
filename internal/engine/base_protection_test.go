package engine

import (
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestBaseRequiresQueueContext(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage"}, m, m)
	e.cfg.Policy.builtInForge = true
	for _, rule := range []forge.BranchProtection{
		{},
		{StatusCheckContexts: []string{"queue"}},
		{EnableStatusCheck: true, StatusCheckContexts: []string{"other"}},
	} {
		m.protection = rule
		if err := e.Reconcile(t.Context()); err == nil || !strings.Contains(err.Error(), "queue") || len(m.staged) != 0 {
			t.Errorf("admitted without required queue context: rule=%+v staged=%v err=%v", rule, m.staged, err)
		}
	}
}

func TestBaseProtectionRemovedBeforeRelease(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue", StagingBranch: "stage"}, m, m)
	e.cfg.Policy.builtInForge = true
	m.protection = forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"queue"}}
	if err := e.Reconcile(t.Context()); err != nil || len(e.active) != 1 {
		t.Fatalf("stage with protection: active=%d err=%v", len(e.active), err)
	}
	a := e.active[0]
	m.protection.EnableStatusCheck = false
	_, _, err := e.land(t.Context(), a.runID, a, releaseChecks{freshGate: true})
	if err == nil || !strings.Contains(err.Error(), "queue") || len(m.nativePending) != 0 {
		t.Fatalf("protection removed: pending=%v err=%v", m.nativePending, err)
	}
}
