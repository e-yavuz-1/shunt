package engine

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/gitops"
	"github.com/rbtr/shunt/internal/hold"
)

type lostPushReply struct{ *mock }

func (s lostPushReply) BuildStaging(ctx context.Context, base, branch string, refs []gitops.MergedRef) (string, int, error) {
	if _, _, err := s.mock.BuildStaging(ctx, base, branch, refs); err != nil {
		return "", 0, err
	}
	return "", 0, errors.New("lost push response")
}

func TestUncertainInitialPush(t *testing.T) {
	for _, mode := range []string{"live", "restart", "interrupted", "default", "checkpoint"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 1)
			f := &busyBranchForge{infraForge: infraForge{m}}
			cfg := Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", GateTimeout: time.Minute}
			if mode != "live" && mode != "default" {
				cfg.Checkpoint = &memoryCheckpointStore{}
			}
			if mode == "default" || mode == "checkpoint" {
				cfg.GateTimeout = 0
			}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			e := New(cfg, f, lostPushReply{m})
			if mode == "interrupted" {
				e.st = interruptedPush{m, cancel}
			}
			if err := e.Reconcile(ctx); err == nil || len(m.staged) != 1 {
				t.Fatalf("expected one uncertain push: %v, %v", m.staged, err)
			}
			f.branch = m.stagingBranches[0]
			e.st = m
			if mode != "live" && mode != "default" {
				saved := cfg.Checkpoint.(*memoryCheckpointStore).saved
				if saved == nil || len(saved.Active) != 1 || len(saved.Pending) != 0 {
					t.Fatalf("expected exactly one guarded push: %+v", saved)
				}
				invalid := saved.Clone()
				invalid.Active[0].Outcome = "success"
				if invalid.Validate() == nil {
					t.Fatal("accepted a successful gate without a staging SHA")
				}
				e = New(cfg, f, m)
			}
			if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 1 {
				t.Fatalf("duplicated a running attempt: %v, %v", m.staged, err)
			}
			f.branch = ""
			if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 2 {
				t.Fatalf("could not retry after stop: %v, %v", m.staged, err)
			}
		})
	}
}

func TestPrePushFailureReleasesReservation(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests, s.InfraThreshold, s.Cooldown = 1, 2, time.Minute
	e.fc = infraForge{m}
	for _, branch := range []string{"first", "second"} {
		if _, err := s.Budget(q, "signal", branch, "infrastructure_error", time.Now().Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	// Fail before creating a checkout, so there cannot be any remote work.
	t.Setenv("TMPDIR", t.TempDir()+"/absent")
	e.st = &gitops.Stager{}
	if err := e.Reconcile(t.Context()); err == nil {
		t.Fatal("expected staging setup failure")
	}
	if slots, err := s.Reservations(q); err != nil || len(slots) != 0 {
		t.Errorf("unused capacity: %v %v", slots, err)
	}
	if state, err := s.Read(q); err != nil || state.Outage == nil || state.Outage.Probe != "" {
		t.Fatalf("unused probe: %+v %v", state.Outage, err)
	}
}

func TestSlotSurvivesLostPushReply(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests = 1
	now := time.Now()
	e.now = func() time.Time { return now }
	e.st = lostPushReply{m}
	m.runStatus = "running"
	if err := e.Reconcile(t.Context()); err == nil || len(m.staged) != 1 {
		t.Fatalf("expected one uncertain push: %v, %v", m.staged, err)
	}
	e.st = m
	for _, delay := range []time.Duration{time.Second, time.Minute} {
		now = now.Add(delay)
		if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 1 {
			t.Fatalf("duplicated a running attempt: %v, %v", m.staged, err)
		}
		slots, err := s.Reservations(q)
		if err != nil || len(slots) != 1 || slots[m.stagingBranches[0]].IsZero() {
			t.Fatalf("lost the original reservation: %v, %v", slots, err)
		}
	}
	m.runStatus = "cancelled"
	now = now.Add(time.Minute)
	if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 2 {
		t.Fatalf("could not retry after stop: %v, %v", m.staged, err)
	}
}

func TestRestartBeforePushIntent(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests = 1
	now := time.Now()
	e.now = func() time.Time { return now }
	if ok, err := e.reserveProbe(t.Context(), "never-pushed", nil, nil); err != nil || !ok {
		t.Fatal(ok, err)
	}
	m.runStatusErr = errors.New("no staging runs to confirm completion")
	restarted := New(e.cfg, m, m)
	restarted.now = func() time.Time { return now.Add(time.Hour) }
	drive(restarted, 1)
	slots, err := s.Reservations(q)
	if err != nil || len(m.staged) != 1 || len(slots) != 1 || !slots["never-pushed"].IsZero() {
		t.Fatal(m.staged, slots, err)
	}
}

func TestInterruptedProbeBeforePush(t *testing.T) {
	interruptedProbe(t, 1)
}

func TestInterruptedProbeWithoutCapacity(t *testing.T) {
	interruptedProbe(t, 0)
}

func interruptedProbe(t *testing.T, limit int) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests, s.InfraThreshold, s.Cooldown = limit, 2, time.Minute
	e.fc = infraForge{m}
	now := time.Now()
	for _, name := range []string{"first", "second"} {
		if _, err := s.Budget(q, "signal", name, "infrastructure_error", now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if ok, err := e.reserveProbe(t.Context(), "never-pushed", nil, nil); err != nil || !ok {
		t.Fatal(ok, err)
	}
	m.runStatusErr = errors.New("no remote run")
	restarted := New(e.cfg, infraForge{m}, m)
	restarted.now = func() time.Time { return now.Add(time.Hour) }
	if err := restarted.Reconcile(t.Context()); err != nil || len(m.staged) != 1 {
		t.Fatal(err, m.staged)
	}
}

func TestResolveMissingProbeDuringCooldown(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests, s.InfraThreshold, s.Cooldown = 1, 2, 10*time.Minute
	now := time.Now().Add(-time.Minute)
	e.now = func() time.Time { return now }
	e.fc = infraForge{m}
	for _, name := range []string{"first", "second"} {
		if _, err := s.Budget(q, "signal", name, "infrastructure_error", now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if ok, err := e.reserveProbe(t.Context(), "missing", nil, nil); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := s.BeginPush(q, "missing"); err != nil {
		t.Fatal(err)
	}
	c := hold.Command{ID: "ack", Action: "resolve_stage", Scope: "queue", Stage: "missing", Reason: "push rejected"}
	if _, err := s.ApplySelected(q, "operator", c, c.Stage); err != nil {
		t.Fatal(err)
	}
	now = now.Add(time.Minute)
	m.runStatusErr = forge.ErrNoStagingRuns
	if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 0 {
		t.Fatal("cooldown bypassed", err, m.staged)
	}
	now = now.Add(s.Cooldown)
	if err := e.Reconcile(t.Context()); err != nil || len(m.staged) != 1 {
		t.Fatal("missing probe blocked retry", err, m.staged)
	}
}

func TestResolveInterruptedCheckpointWithKnownSHA(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	e.cfg.Checkpoint = &memoryCheckpointStore{}
	e.cfg.GateTimeout = time.Minute
	m.runStatus = "pending"
	drive(e, 1)
	branch := m.stagingBranches[0]
	c := hold.Command{ID: "ack", Action: "resolve_stage", Scope: "queue", Stage: branch, Reason: "ref and runs removed"}
	if _, err := s.ApplySelected(q, "operator", c, branch); !errors.Is(err, hold.ErrConflict) {
		t.Fatal("accepted live batch", err)
	}
	f := &busyBranchForge{infraForge: infraForge{m}, branch: branch, err: forge.ErrNoStagingRuns}
	restarted := New(e.cfg, f, m)
	if err := restarted.Reconcile(t.Context()); !errors.Is(err, forge.ErrNoStagingRuns) || len(m.staged) != 1 {
		t.Fatal("missing run must require confirmation", err, m.staged)
	}
	if _, err := s.ApplySelected(q, "operator", c, branch); err != nil {
		t.Fatal("could not confirm interrupted stage", err)
	}
	f.err = nil
	drive(restarted, 1)
	if len(m.staged) != 1 {
		t.Fatal("confirmation overrode a running workflow", m.staged)
	}
	f.err = forge.ErrNoStagingRuns
	if err := New(e.cfg, f, m).Reconcile(t.Context()); err != nil || len(m.staged) != 2 {
		t.Fatal("confirmation lost after takeover", err, m.staged)
	}
}

func TestRetiredQueueReleasesPreparingProbe(t *testing.T) {
	m := newMock(-1, 1)
	e, s, q := holdEngine(t, 0, m)
	s.MaxTests, s.InfraThreshold, s.Cooldown = 1, 2, time.Minute
	e.fc = infraForge{m}
	now := time.Now()
	for _, name := range []string{"first", "second"} {
		if _, err := s.Budget(q, "signal", name, "infrastructure_error", now.Add(-time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if ok, err := e.reserveProbe(t.Context(), "never-pushed", nil, nil); err != nil || !ok {
		t.Fatal(ok, err)
	}
	slots, err := s.ActiveReservations()
	if err != nil || len(slots) != 1 || !slots[0].Preparing {
		t.Fatal(slots, err)
	}
	if err := s.ReleaseRetired(slots[0]); err != nil {
		t.Fatal(err)
	}
	f := &busyBranchForge{infraForge: infraForge{m}, branch: "never-pushed", err: forge.ErrNoStagingRuns}
	restarted := New(e.cfg, f, m)
	restarted.now = func() time.Time { return now.Add(time.Second) }
	drive(restarted, 1)
	if len(m.staged) != 0 {
		t.Fatal("retirement skipped cooldown")
	}
	restarted.now = func() time.Time { return now.Add(time.Hour) }
	if err := restarted.Reconcile(t.Context()); err != nil || len(m.staged) != 1 {
		t.Fatal("retired preparation blocked rediscovery", err, m.staged)
	}
}
