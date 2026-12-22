package hold_test

import (
	"database/sql"
	"os"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/checkpoint/postgres"
	"github.com/rbtr/shunt/internal/hold"
)

func TestHoldTakeoverPostgres(t *testing.T) {
	if os.Getenv("SHUNT_TEST_POSTGRES") != "1" {
		t.Skip("requires a disposable PostgreSQL cluster")
	}
	db, err := sql.Open("pgx", "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	leases := postgres.New(db, "")
	if err := leases.ApplyMigrations(ctx); err != nil {
		t.Fatal(err)
	}
	q := hold.Queue{Owner: "org", Repo: "repo", Base: "main"}
	key := checkpoint.QueueKey{Owner: q.Owner, Repo: q.Repo, Base: q.Base}
	take := func(id string) *hold.Store {
		t.Helper()
		if ok, err := leases.AcquireLease(ctx, key, id, time.Minute); err != nil || !ok {
			t.Fatalf("acquire: %v %v", ok, err)
		}
		s, err := hold.OpenPostgres(db, id, 2)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := take("first")
	c := hold.Command{ID: "pause", Action: "hold", Scope: "queue", Reason: "review"}
	if _, err := first.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE shunt_queue_leases SET expires_at = now() WHERE holder_id = 'first'"); err != nil {
		t.Fatal(err)
	}
	second := take("second")
	if finish, err := second.BeginRelease(q, 1, "head"); err != nil || finish != nil {
		t.Fatalf("lost hold on takeover: %v", err)
	}
	if e, err := second.Receipt(q, "alice", c); err != nil || e.ID != c.ID {
		t.Fatalf("lost receipt: %v", err)
	}
	c.ID, c.Action = "resume", "unhold"
	if _, err := first.Apply(q, "alice", c); err == nil {
		t.Fatal("stale writer released the hold")
	}
	if _, err := second.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	second.Retention = time.Hour
	if err := second.Refresh(q, time.Now().Add(2*time.Hour), nil); err != nil {
		t.Fatal(err)
	}
	if event, err := second.Lookup(q, "alice", "pause"); err != nil || event.ID != "" {
		t.Fatalf("expired receipt: %v %v", event, err)
	}
	if state, err := second.Read(q); err != nil || len(state.Holds) != 0 {
		t.Fatalf("resume: %v %v", state, err)
	}
}
