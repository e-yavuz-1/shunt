package checkpoint_test

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/checkpoint/bolt"
	"github.com/rbtr/shunt/internal/checkpoint/postgres"
)

func TestTraceBolt(t *testing.T) {
	store, err := bolt.Open(filepath.Join(t.TempDir(), "queue.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	checkTrace(t, store)
}

func TestTracePostgres(t *testing.T) {
	if os.Getenv("SHUNT_TEST_POSTGRES") != "1" {
		t.Skip("requires a disposable PostgreSQL cluster")
	}
	db, err := sql.Open("pgx", "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	store := postgres.New(db, "history")
	if err := store.ApplyMigrations(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	key := checkpoint.QueueKey{Owner: "owner", Repo: "project", Base: "main"}
	if ok, err := store.AcquireLease(ctx, key, "first", time.Minute); err != nil || !ok {
		t.Fatal(ok, err)
	}
	checkTrace(t, store)
	prior := store.LeaseContext(ctx, key)
	if ok, err := store.AcquireLease(ctx, key, "first", 2*time.Minute); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if err := store.DeleteQueue(prior, key); err == nil {
		t.Fatal("previous lease term deleted checkpoint")
	}

	second, err := sql.Open("pgx", "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer second.Close()
	next := postgres.New(second, "history")
	if ok, err := next.AcquireLease(ctx, key, "second", time.Minute); err != nil || ok {
		t.Fatal(ok, err)
	}
	if err := next.DeleteQueue(ctx, key); err == nil {
		t.Fatal("standby removed a live checkpoint")
	}
	if _, err := db.ExecContext(ctx, "UPDATE shunt_queue_leases_history SET expires_at = now() WHERE owner = 'owner' AND repo = 'project' AND base = 'main'"); err != nil {
		t.Fatal(err)
	}
	if ok, err := next.AcquireLease(ctx, key, "second", time.Minute); err != nil || !ok {
		t.Fatal(ok, err)
	}
	got, ok, err := next.LoadQueue(ctx, key)
	if err != nil || !ok || len(got.Trace) == 0 || len(got.Retired) != 1 || got.Retired[0].Retries != 2 {
		t.Fatalf("missing history or cleanup after takeover: %v", err)
	}
	stale := got.Clone()
	got.Retired[0].Retries = 3
	if err := next.SaveQueue(ctx, got); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveQueue(ctx, stale); err == nil {
		t.Error("former leader overwrote checkpoint")
	}
	if err := store.DeleteQueue(ctx, key); err == nil {
		t.Error("former leader deleted checkpoint")
	}
	saved, ok, err := next.LoadQueue(ctx, key)
	if err != nil || !ok || len(saved.Retired) != 1 || saved.Retired[0].Retries != 3 {
		t.Fatal("lost new owner's checkpoint", err)
	}
	if err := next.DeleteQueue(ctx, key); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE shunt_queue_leases_history SET expires_at = now() WHERE owner = 'owner' AND repo = 'project' AND base = 'main'"); err != nil {
		t.Fatal(err)
	}
}

func checkTrace(t *testing.T, store checkpoint.Store) {
	t.Helper()
	key := checkpoint.QueueKey{Owner: "owner", Repo: "project", Base: "main"}
	for _, data := range []string{`{}`, `{"trace":[{"id":"original"}],"Retired":[{"Branch":"stage-100-1","SHA":"abc","Retries":2}]}`} {
		var snapshot checkpoint.QueueSnapshot
		if err := json.Unmarshal([]byte(data), &snapshot); err != nil {
			t.Fatal(err)
		}
		snapshot.Key = key
		saved := snapshot.Clone()
		if len(snapshot.Trace) > 0 {
			snapshot.Trace[0] = '!'
			snapshot.Retired[0].Retries = 3
		}
		if err := store.SaveQueue(t.Context(), saved); err != nil {
			t.Fatal(err)
		}
		got, ok, err := store.LoadQueue(t.Context(), key)
		if err != nil || !ok {
			t.Fatalf("load: %t %v", ok, err)
		}
		if data == "{}" {
			if len(got.Trace) != 0 {
				t.Fatal("unexpected history in a legacy snapshot")
			}
			continue
		}
		if len(got.Retired) != 1 || got.Retired[0].Retries != 2 {
			t.Fatalf("lost staging cleanup: %#v", got.Retired)
		}
		var history []struct{ ID string }
		if err := json.Unmarshal(got.Trace, &history); err != nil || len(history) != 1 || history[0].ID != "original" {
			t.Fatalf("unexpected history after round trip: %s (%v)", got.Trace, err)
		}
	}
}
