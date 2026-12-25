package mq

import (
	"context"
	"encoding/json"
	"testing"
)

type protectedForge struct{ ForgeClient }

func (protectedForge) ProtectedBranch(context.Context, string, string, string) (BranchProtection, error) {
	var rule BranchProtection
	err := json.Unmarshal([]byte(`{"enable_status_check":true,"status_check_contexts":["ci"]}`), &rule)
	return rule, err
}

func TestAdapterPreservesRequiredChecks(t *testing.T) {
	a := adapter{fc: protectedForge{}}
	p, err := a.ProtectedBranch(t.Context(), "o", "r", "main")
	if err != nil || !p.EnableStatusCheck || len(p.StatusCheckContexts) != 1 || p.StatusCheckContexts[0] != "ci" {
		t.Fatalf("protection = %+v, err = %v", p, err)
	}
}
