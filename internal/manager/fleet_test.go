package manager

import (
	"context"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/engine"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/metrics"
)

type fleetStore struct {
	engine.ForgeAPI
	owner       string
	expires     time.Time
	acquired    int
	lists       int
	protections int
	fail        bool
}

func (s *fleetStore) AcquireLease(_ context.Context, _ checkpoint.QueueKey, holder string, ttl time.Duration) (bool, error) {
	if holder != s.owner && time.Now().Before(s.expires) {
		return false, nil
	}
	s.acquired++
	s.owner, s.expires = holder, time.Now().Add(ttl)
	return true, nil
}

func (s *fleetStore) RenewLease(ctx context.Context, key checkpoint.QueueKey, holder string, ttl time.Duration) (bool, error) {
	if s.fail {
		s.fail = false
		return false, context.DeadlineExceeded
	}
	if s.owner != holder || !time.Now().Before(s.expires) {
		return false, nil
	}
	s.expires = time.Now().Add(ttl)
	return true, nil
}

func (s *fleetStore) ListOpenPRs(context.Context, string, string, string) ([]forge.PullRequest, error) {
	s.lists++
	return nil, nil
}

func (s *fleetStore) ProtectedBranch(context.Context, string, string, string) (forge.BranchProtection, error) {
	s.protections++
	return forge.BranchProtection{}, nil
}

func (s *fleetStore) replica(t *testing.T, name string) *Manager {
	m := newTestManager(t, 2)
	cfg := engine.Config{Owner: "o", Repo: "r", Base: "main", Metrics: m.cfg.Metrics, Lease: s, LeaseHolderID: name, LeaseTTL: time.Minute}
	m.engines["queue"] = newManagedEngine(engine.New(cfg, s, nil), cfg)
	return m
}

func TestStalledFleetAllowsTakeover(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := new(fleetStore)
		a, b := s.replica(t, "a"), s.replica(t, "b")
		defer a.Close()
		defer b.Close()
		stall, release := context.WithCancel(t.Context())
		defer release()
		a.engines["slow"] = newManagedEngine(&fakeReconciler{fn: func(context.Context) error {
			<-stall.Done()
			return nil
		}}, engine.Config{})
		go a.Tick(t.Context())
		synctest.Wait()
		if s.owner != "a" {
			t.Fatal("missing first owner")
		}
		q := metrics.Labels{Owner: "o", Repo: "r", Base: "main"}
		a.cfg.Metrics.ObserveQueue(q, 1, true)
		time.Sleep(5 * time.Minute)
		b.Tick(t.Context())
		if s.owner != "b" {
			t.Error("stalled manager kept idle ownership")
		}
		release()
		synctest.Wait()
		a.Tick(t.Context())
		for _, queue := range a.cfg.Metrics.StatusSnapshot().Queues {
			if queue.ActiveBatch || queue.QueueDepth != 0 {
				t.Fatal("previous leader still reports active work")
			}
		}
	})
}

func TestIdleRenewalRecoversTransientFailure(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		s := &fleetStore{fail: true}
		m := s.replica(t, "worker")
		defer m.Close()
		m.Tick(t.Context())
		time.Sleep(30 * time.Second)
		m.Tick(t.Context())
		if s.acquired != 1 {
			t.Error("reloaded despite uninterrupted lease")
		}
		if s.protections != 0 {
			t.Error("read admission protection without any open PR")
		}
	})
}

func BenchmarkIdleFleet(b *testing.B) {
	for _, n := range []int{1, 10, 50} {
		b.Run(strconv.Itoa(n), func(b *testing.B) {
			m := newTestManager(b, 1)
			defer m.Close()
			s := new(fleetStore)
			for i := range n {
				repo := "repo" + strconv.Itoa(i)
				cfg := engine.Config{Owner: "o", Repo: repo, Base: "main", Metrics: m.cfg.Metrics}
				m.engines[repo] = newManagedEngine(engine.New(cfg, s, nil), cfg)
			}
			b.ReportAllocs()
			for b.Loop() {
				m.Tick(b.Context())
			}
			b.ReportMetric(float64(s.lists+s.protections)/float64(b.N), "reads/op")
		})
	}
}
