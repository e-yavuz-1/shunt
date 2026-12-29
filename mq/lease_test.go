package mq

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rbtr/shunt/mq/checkpoint"
)

type busyStore struct {
	checkpoint.Store
	holder string
	ttl    time.Duration
}

func (s *busyStore) AcquireLease(_ context.Context, _ checkpoint.QueueKey, holder string, ttl time.Duration) (bool, error) {
	s.holder, s.ttl = holder, ttl
	return false, nil
}

func (*busyStore) LoadQueue(context.Context, checkpoint.QueueKey) (checkpoint.QueueSnapshot, bool, error) {
	return checkpoint.QueueSnapshot{}, false, errors.New("read checkpoint without owning the queue")
}

func TestPublicEngineRespectsLease(t *testing.T) {
	store := &busyStore{}
	cfg := &Config{Owner: "o", Repo: "r", Base: "main", LeaseTTL: time.Minute, Checkpoint: store}
	var previous string
	for range 2 {
		if err := New(cfg, nil, nil).Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		if store.holder == "" || store.holder == previous || store.ttl != cfg.LeaseTTL {
			t.Fatal("expected a distinct holder and the configured TTL")
		}
		previous = store.holder
	}
	cfg.LeaseTTL = 0
	if err := New(cfg, nil, nil).Reconcile(t.Context()); err != nil || store.ttl != 45*time.Second {
		t.Fatalf("default lease: ttl=%s err=%v", store.ttl, err)
	}
}
