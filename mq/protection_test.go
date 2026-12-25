package mq

import (
	"context"
	"testing"
)

// Existing clients can use BranchProtection as a map key.
var _ map[BranchProtection]bool

type protectedForge struct{ ForgeClient }

func (protectedForge) ProtectedBranch(context.Context, string, string, string) (BranchProtection, error) {
	return BranchProtection{2, false, false, false, false, false}, nil
}

type checkingForge struct{ protectedForge }

func (checkingForge) ProtectedBranchWithChecks(_ context.Context, _, _, branch string) (BranchProtection, []string, error) {
	if branch == "missing" {
		return BranchProtection{}, nil, context.Canceled
	}
	return BranchProtection{RequiredApprovals: 1}, []string{"ci"}, nil
}

func TestAdapterPreservesRequiredChecks(t *testing.T) {
	a := adapter{fc: protectedForge{}}
	p, err := a.ProtectedBranch(t.Context(), "o", "r", "main")
	if err != nil || p.EnableStatusCheck || p.RequiredApprovals != 2 {
		t.Fatalf("legacy protection = %+v, err = %v", p, err)
	}
	a.fc = checkingForge{}
	p, err = a.ProtectedBranch(t.Context(), "o", "r", "main")
	if err != nil || p.RequiredApprovals != 1 || !p.EnableStatusCheck || len(p.StatusCheckContexts) != 1 || p.StatusCheckContexts[0] != "ci" {
		t.Fatalf("protection = %+v, err = %v", p, err)
	}
	if _, err := a.ProtectedBranch(t.Context(), "o", "r", "missing"); err != context.Canceled {
		t.Fatalf("unexpected fallback: %v", err)
	}
}
