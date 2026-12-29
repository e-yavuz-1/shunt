package mq

import (
	"context"
	"testing"
	"time"

	"github.com/rbtr/shunt/mq/checkpoint"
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

type standbyStore struct {
	checkpoint.Store
	holder string
	ttl    time.Duration
	loads  int
}

func (s *standbyStore) AcquireLease(_ context.Context, _ checkpoint.QueueKey, holder string, ttl time.Duration) (bool, error) {
	s.holder, s.ttl = holder, ttl
	return false, nil
}

func (s *standbyStore) LoadQueue(context.Context, checkpoint.QueueKey) (checkpoint.QueueSnapshot, bool, error) {
	s.loads++
	return checkpoint.QueueSnapshot{}, false, context.Canceled
}

func TestEmbeddedLease(t *testing.T) {
	store := &standbyStore{}
	cfg := Config{Owner: "o", Repo: "r", Base: "main", Checkpoint: store, LeaseTTL: time.Minute}
	var previous string
	for range 2 {
		e := New(&cfg, &scopedForge{}, nil)
		if err := e.Reconcile(t.Context()); err != nil || store.loads != 0 || store.ttl != cfg.LeaseTTL || store.holder == previous {
			t.Fatalf("standby err=%v loads=%d ttl=%v unique=%t", err, store.loads, store.ttl, store.holder != previous)
		}
		previous = store.holder
	}
	cfg.LeaseTTL = 0
	if err := New(&cfg, &scopedForge{}, nil).Reconcile(t.Context()); err == nil || store.loads != 1 {
		t.Fatal("default host-managed ownership changed")
	}
}
