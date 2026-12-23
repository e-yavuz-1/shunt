package postgres

import (
	"database/sql"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/rbtr/shunt/internal/checkpoint"
)

func TestRecoveryUpgrade(t *testing.T) {
	ctx := t.Context()
	open := func() *sql.DB {
		db, err := sql.Open("pgx", "sslmode=disable")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { db.Close() })
		return db
	}
	db := open()
	if _, err := db.ExecContext(ctx, PostgresMigrationV1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "INSERT INTO shunt_queue_state(owner,repo,base,pending) VALUES('o','r','main','[[1]]')"); err != nil {
		t.Fatal(err)
	}
	key := checkpoint.QueueKey{Owner: "o", Repo: "r", Base: "main"}
	a, b := New(db, ""), New(open(), "")
	for _, store := range []*Store{a, b} {
		if err := store.ApplyMigrations(ctx); err != nil {
			t.Fatal(err)
		}
	}
	s, ok, err := a.LoadQueue(ctx, key)
	if err != nil || !ok || len(s.MergeStrikes) != 0 || s.Pending[0][0] != 1 {
		t.Fatalf("upgrade: %+v %v", s, err)
	}
	if held, err := a.AcquireLease(ctx, key, "first", time.Minute); err != nil || !held {
		t.Fatalf("first lease: %v %v", held, err)
	}
	s.MergeStrikes = map[string]int{"head": 1}
	if err := a.SaveQueue(ctx, s); err != nil {
		t.Fatal(err)
	}
	if held, err := b.AcquireLease(ctx, key, "second", time.Minute); err != nil || held {
		t.Fatalf("competing lease: %v %v", held, err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE shunt_queue_leases SET expires_at = now() WHERE owner = 'o'"); err != nil {
		t.Fatal(err)
	}
	if held, err := b.AcquireLease(ctx, key, "second", time.Minute); err != nil || !held {
		t.Fatalf("takeover: %v %v", held, err)
	}
	got, ok, err := b.LoadQueue(ctx, key)
	if err != nil || !ok || got.MergeStrikes["head"] != 1 || got.Pending[0][0] != 1 {
		t.Fatalf("takeover: %+v %v", got, err)
	}
}
