package mq

import (
	"context"
	"testing"
)

type scopedForge struct {
	ForgeClient
	base string
}

func (f *scopedForge) ListOpenPRs(_ context.Context, _, _, base string) ([]PullRequest, error) {
	f.base = base
	return nil, nil
}

func TestAdapterKeepsOpenPRsScopedToQueueBase(t *testing.T) {
	fc := &scopedForge{}
	a := adapter{fc: fc, base: "stable"}
	if _, err := a.ListOpenPRs(t.Context(), "o", "r", ""); err != nil {
		t.Fatal(err)
	}
	if fc.base != "stable" {
		t.Fatalf("base = %q, want stable", fc.base)
	}
}
