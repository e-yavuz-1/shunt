package engine

import (
	"database/sql"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/rbtr/shunt/internal/checkpoint/postgres"
	"github.com/rbtr/shunt/internal/hold"
)

func TestHeldBatchTakeoverPostgres(t *testing.T) {
	if os.Getenv("SHUNT_TEST_POSTGRES") != "1" {
		t.Skip("requires a disposable PostgreSQL cluster")
	}
	ctx := t.Context()
	m := newMock(-1, 1, 2)
	m.prs[1].Head.Sha = strings.Repeat("a", 40)
	m.runStatus = "running"
	replica := func(id string) (*Engine, *sql.DB) {
		t.Helper()
		db, err := sql.Open("pgx", "sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		cp := postgres.New(db, "")
		if err := cp.ApplyMigrations(ctx); err != nil {
			t.Fatal(err)
		}
		s, err := hold.OpenPostgres(db, id, 2)
		if err != nil {
			t.Fatal(err)
		}
		cfg := Config{Owner: "org", Repo: "repo", Base: "main", StagingBranch: "stage", StatusCtx: "queue",
			Checkpoint: cp, Lease: cp, LeaseHolderID: id, Policy: Policy{Holds: s}}
		return New(cfg, m, m), db
	}
	first, db := replica("first")
	second, standby := replica("second")
	poll := func(e *Engine) {
		t.Helper()
		if err := e.Reconcile(ctx); err != nil {
			t.Fatal(err)
		}
		m.advanceNative()
	}
	poll(first)
	poll(second)
	// A polling gap must preserve a running test. Also exercise first to
	// other to first without the returning worker observing a refused poll.
	other, _ := replica("other")
	stage := first.active[0].stagingSHA
	for _, next := range []*Engine{first, other, first} {
		if _, err := db.ExecContext(ctx, "UPDATE shunt_queue_leases SET expires_at=now() WHERE owner='org' AND repo='repo' AND base='main'"); err != nil {
			t.Fatal(err)
		}
		previous := first.active[0]
		poll(next)
		if !next.leaseHeld || len(next.active) != 1 || next.active[0].stagingSHA != stage || len(m.staged) != 1 {
			t.Fatalf("worker %s failed to resume running test: %v", next.cfg.LeaseHolderID, m.staged)
		}
		if next == first && first.active[0] == previous {
			t.Fatal("returning worker retained volatile state across expiry")
		}
	}
	q := first.holdQueue()
	a := first.active[0]
	c := hold.Command{ID: "stop", Action: "cancel_hold", PR: 1, SHA: m.prs[1].Head.Sha, Scope: "sha",
		Stage: a.stagingBranch, Run: 7, Reason: "review"}
	s := first.cfg.Policy.Holds
	event, err := s.ApplySelected(q, "operator", c, a.stagingSHA)
	if err != nil {
		t.Fatal(err)
	}
	event.Result = "sent"
	if err := s.Finish(event); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := first.Reconcile(ctx); err == nil || len(m.staged) != 1 || len(m.statuses) != 0 {
		t.Fatal("disconnected leader advanced the queue")
	}
	poll(second)
	if len(second.active) != 0 {
		t.Fatal("standby took over before expiry")
	}
	if _, err := standby.ExecContext(ctx, "UPDATE shunt_queue_leases SET expires_at=now() WHERE holder_id='first'"); err != nil {
		t.Fatal(err)
	}
	// A replica without the hold policy must not resume this checkpoint.
	shared := second.cfg.Policy.Holds
	second.cfg.Policy.Holds = nil
	if err := second.Reconcile(ctx); err == nil || len(second.active) != 0 {
		t.Fatal("replica without holds resumed protected work")
	}
	second.cfg.Policy.Holds = shared
	m.runStatus = "cancelled"
	poll(second)
	poll(second)
	if len(m.staged) != 1 {
		t.Fatal("started replacement before cancellation confirmation")
	}
	second.now = func() time.Time { return time.Now().Add(time.Minute) }
	poll(second)
	m.runStatus = "success"
	for range 4 {
		poll(second)
	}
	if fmt.Sprint(m.staged) != "[[1 2] [2]]" || fmt.Sprint(m.merged) != "[2]" || len(m.bounced) != 0 || len(second.trees) != 0 {
		t.Fatalf("unexpected recovery: staged=%v merged=%v bounced=%v", m.staged, m.merged, m.bounced)
	}
	restarted, _ := replica("restarted")
	if _, err := standby.ExecContext(ctx, "UPDATE shunt_queue_leases SET expires_at=now() WHERE holder_id='second'"); err != nil {
		t.Fatal(err)
	}
	poll(restarted)
	current := restarted.cfg.Policy.Holds
	if receipt, err := current.Receipt(q, "operator", c); err != nil || receipt.Result != "cancelled" || len(m.staged) != 2 {
		t.Fatal("restart lost the decision or repeated the attempt")
	}
	resume := hold.Command{ID: "resume", Action: "unhold", Scope: "sha", PR: 1, SHA: c.SHA, Reason: "ready", IfHold: "operator/stop"}
	if _, err := current.Apply(q, "operator", resume); err != nil {
		t.Fatal(err)
	}
	for range 4 {
		poll(restarted)
	}
	if fmt.Sprint(m.merged) != "[2 1]" {
		t.Fatalf("resume after restart: %v", m.merged)
	}

	restarted.fc = retiringQueue{m, func() {
		if _, err := standby.ExecContext(ctx, "UPDATE shunt_queue_leases SET expires_at=now() WHERE holder_id='restarted'"); err != nil {
			t.Fatal(err)
		}
	}}
	restarted.publishBatches()
	if value, err := current.Report(q)(ctx, false); err == nil || value != nil {
		t.Fatal("operator report survived lease expiry during forge lookup")
	}
}
