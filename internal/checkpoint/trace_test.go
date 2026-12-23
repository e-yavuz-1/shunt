package checkpoint_test

import (
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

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
	checkTrace(t, store)
}

func checkTrace(t *testing.T, store checkpoint.Store) {
	t.Helper()
	key := checkpoint.QueueKey{Owner: "owner", Repo: "project", Base: "main"}
	for _, data := range []string{`{}`, `{"trace":[{"id":"original"}]}`} {
		var snapshot checkpoint.QueueSnapshot
		if err := json.Unmarshal([]byte(data), &snapshot); err != nil {
			t.Fatal(err)
		}
		snapshot.Key = key
		if err := store.SaveQueue(t.Context(), snapshot.Clone()); err != nil {
			t.Fatal(err)
		}
		got, ok, err := store.LoadQueue(t.Context(), key)
		if err != nil || !ok {
			t.Fatalf("load: %t %v", ok, err)
		}
		raw, err := json.Marshal(got)
		if err != nil {
			t.Fatal(err)
		}
		var result struct{ Trace []struct{ ID string } }
		if err := json.Unmarshal(raw, &result); err != nil {
			t.Fatal(err)
		}
		if data == "{}" && result.Trace != nil || data != "{}" && (len(result.Trace) != 1 || result.Trace[0].ID != "original") {
			t.Fatalf("unexpected history after round trip: %s", raw)
		}
	}
}
