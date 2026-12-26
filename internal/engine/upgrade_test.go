package engine

import (
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"testing"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/rbtr/shunt/internal/checkpoint/bolt"
	"github.com/rbtr/shunt/internal/checkpoint/postgres"
	"github.com/rbtr/shunt/internal/hold"
)

// The upgrade job builds this fixture with both revisions. Each phase runs
// in a separate process. Only the queue and hold stores cross the boundary.
func TestQueueUpgrade(t *testing.T) {
	phase := os.Getenv("SHUNT_TEST_UPGRADE")
	if phase == "" {
		t.Skip("requires disposable upgrade stores")
	}
	ctx := t.Context()
	check := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	cfg := Config{Owner: "org", Repo: "repo", Base: "main", StagingBranch: "stage", StatusCtx: "queue"}
	var store *hold.Store
	if dir := os.Getenv("SHUNT_TEST_DIR"); dir != "" {
		cp, err := bolt.Open(filepath.Join(dir, "queue.db"))
		check(err)
		defer cp.Close()
		cfg.Checkpoint = cp
		store, err = hold.Open(filepath.Join(dir, "holds.db"), 0)
		check(err)
	} else if os.Getenv("SHUNT_TEST_POSTGRES") == "1" {
		db, err := sql.Open("pgx", "sslmode=disable")
		check(err)
		defer db.Close()
		cp := postgres.New(db, "")
		check(cp.ApplyMigrations(ctx))
		cfg.Checkpoint, cfg.Lease, cfg.LeaseHolderID = cp, cp, "upgrade"
		store, err = hold.OpenPostgres(db, cfg.LeaseHolderID, 0)
		check(err)
	} else {
		t.Fatal("missing upgrade backend")
	}
	defer store.Close()
	cfg.Policy.Holds = store
	checkActiveUpgrade(t, cfg, phase)
	m := newMock(-1, 1, 2)
	e := New(cfg, m, m)
	if cfg.Lease != nil {
		owned, err := e.acquireLease(ctx)
		check(err)
		if !owned {
			t.Fatal("missing lease")
		}
	}
	check(e.loadCheckpoint(ctx))
	q := e.holdQueue()
	cmd := hold.Command{ID: "review", Action: "hold", Scope: "pr", PR: 2, Reason: "review"}
	if phase == "seed" {
		_, err := store.Apply(q, "operator", cmd)
		check(err)
		e.enqueue([]int{1})
		check(e.saveCheckpoint(ctx))
		return
	}
	state, err := store.ReadOwned(q)
	check(err)
	if !state.Match(2, m.prs[2].Head.Sha).Held || fmt.Sprint(e.pending) != "[[1]]" {
		t.Fatal("lost hold or pending PR")
	}
	if phase == "restore" {
		// Restoring storage cannot undo a merge on the forge.
		m.prs[1].Merged, m.prs[1].State = true, "closed"
	} else if phase != "upgrade" {
		t.Fatal("unknown phase")
	}
	for range 5 {
		check(e.Reconcile(ctx))
		m.advanceNative()
	}
	if phase == "restore" {
		if len(m.staged)+len(m.statuses)+len(e.pending) != 0 {
			t.Fatal("replayed work after rollback")
		}
	} else if fmt.Sprint(m.merged) != "[1]" || len(m.statuses) != 1 || len(m.staged) != 1 {
		t.Fatalf("unexpected upgrade outcome: %v %v %v", m.merged, m.statuses, m.staged)
	}
	state, err = store.ReadOwned(q)
	check(err)
	if !state.Match(2, m.prs[2].Head.Sha).Held {
		t.Fatal("lost hold during reconcile")
	}
}

// Keep a second queue at the boundary between a successful status write
// and the forge completing the merge. Exercise both upgrade and rollback.
func checkActiveUpgrade(t *testing.T, cfg Config, phase string) {
	t.Helper()
	cfg.Repo = "active"
	m := newMock(-1, 1, 2)
	e := New(cfg, m, m)
	if phase == "seed" {
		for range 2 {
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if fmt.Sprint(m.staged) != "[[1 2]]" || len(e.active) != 1 || e.active[0].releasedPR != 1 ||
			len(m.nativePending) != 1 || m.nativePending[1] != m.prs[1].Head.Sha {
			t.Fatalf("expected first release in flight, staged %v pending %v", m.staged, m.nativePending)
		}
		return
	}

	// Reconstruct the external merge that completed while Shunt was down.
	m.nativePending[1] = m.prs[1].Head.Sha
	m.advanceNative()
	for range 5 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
		m.advanceNative()
	}
	if len(m.staged) != 0 || fmt.Sprint(m.merged) != "[1 2]" || fmt.Sprint(m.statuses) != "[head-2:success]" {
		t.Fatalf("%s: staged %v merged %v statuses %v", phase, m.staged, m.merged, m.statuses)
	}
}
