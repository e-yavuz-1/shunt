package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
	bolt "go.etcd.io/bbolt"
)

func TestHoldControlIntegration(t *testing.T) {
	if os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" {
		t.Skip("requires the disposable Forgejo integration repository")
	}
	q := hold.Queue{Owner: os.Getenv("SHUNT_FORGE_OWNER"), Repo: os.Getenv("SHUNT_FORGE_REPO"), Base: os.Getenv("SHUNT_FORGE_BASE")}
	token := os.Getenv("SHUNT_FORGE_TOKEN")
	fc := forge.New(os.Getenv("SHUNT_FORGE_INSTANCE"), token)
	t.Setenv("SHUNT_HOLD_DB", filepath.Join(t.TempDir(), "holds.db"))
	t.Setenv("SHUNT_HOLD_ACL", "{}")
	t.Setenv("SHUNT_QUARANTINE_FAILURES", "0")
	h, err := openControls(fc, "", "", nil, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	defer h.store.Close()
	role, err := fc.Role(t.Context(), q.Owner, q.Repo, q.Owner)
	if err != nil {
		t.Fatal("could not read repository owner permission")
	}
	t.Logf("repository owner permission: %q", role)
	h.store.Publish(q, nil)
	server := httptest.NewServer(newHTTPMux(nil, webhookConfig{Controls: h}))
	defer server.Close()
	t.Setenv("SHUNT_API_URL", server.URL)
	t.Setenv("SHUNT_OPERATOR_TOKEN", token)
	for _, action := range []string{"hold", "holds", "unhold"} {
		op := operation{Queue: q, Command: hold.Command{ID: action, Scope: "queue", Reason: "integration test"}}
		data, err := json.Marshal(op)
		if err != nil {
			t.Fatal(err)
		}
		if err := runControl([]string{action, string(data)}); err != nil {
			t.Fatal(err)
		}
		state, err := h.store.Read(q)
		if err != nil || state.Match(1, "head").Held != (action != "unhold") {
			t.Fatalf("unexpected queue state after %s: %v", action, err)
		}
	}
}

func TestHoldImportPostgres(t *testing.T) {
	if os.Getenv("SHUNT_TEST_POSTGRES") != "1" {
		t.Skip("requires a disposable PostgreSQL cluster")
	}
	if src := os.Getenv("SHUNT_TEST_IMPORT"); src != "" {
		os.Args = []string{"shunt", "import-holds", src}
		main()
		return
	}
	path := filepath.Join(t.TempDir(), "holds.db")
	s, err := hold.Open(path, 2)
	if err != nil {
		t.Fatal(err)
	}
	q := hold.Queue{Owner: "org", Repo: "repo", Base: "main"}
	c := hold.Command{ID: "pause", Action: "hold", Scope: "queue", Reason: "review"}
	if _, err := s.Apply(q, "operator", c); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Failure(q, 1, "head", "first"); err != nil {
		t.Fatal(err)
	}
	s.MaxTests, s.RetryBudget = 1, 1
	for _, branch := range []string{"first", "second", ""} {
		if ok, err := s.Capacity(q, branch, "ab01", map[string]bool{}, time.Now()); err != nil || ok != (branch != "") {
			t.Fatal(branch, ok, err)
		}
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("SHUNT_POSTGRES_DSN", "sslmode=disable")
	run := func() error {
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestHoldImportPostgres$")
		cmd.Env = append(os.Environ(), "SHUNT_TEST_IMPORT="+path)
		return cmd.Run()
	}
	valid := path
	path = filepath.Join(t.TempDir(), "broken.db")
	db, err := bolt.Open(path, 0600, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := db.Update(func(tx *bolt.Tx) error {
		key, _ := json.Marshal(q)
		b, err := tx.CreateBucket(key)
		if err != nil {
			return err
		}
		if err := b.Put([]byte("failures:1:head"), []byte("1")); err != nil {
			return err
		}
		return b.Put([]byte("state"), []byte(`{"holds":[{}]}`))
	}); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	if err := run(); err == nil {
		t.Fatal("imported malformed hold")
	}
	path = valid
	if err := run(); err != nil {
		t.Fatalf("import failed: %v", err)
	}
	if err := run(); err == nil {
		t.Fatal("overwrote existing destination")
	}
	cp, err := openCheckpointStore(t.Context(), slog.Default())
	if err != nil {
		t.Fatal(err)
	}
	defer cp.Close()
	pg := cp.(*postgresCheckpointStore)
	key := checkpoint.QueueKey{Owner: q.Owner, Repo: q.Repo, Base: q.Base}
	if ok, err := pg.AcquireLease(t.Context(), key, "new", time.Minute); err != nil || !ok {
		t.Fatalf("lease: %v", err)
	}
	dst, err := hold.OpenPostgres(pg.db, "new", 2)
	if err != nil {
		t.Fatal(err)
	}
	dst.MaxTests, dst.RetryBudget = 1, 1
	for _, key := range []string{"ab01", "ab02", "cd01"} {
		if ok, err := dst.Capacity(q, "stage", key, map[string]bool{}, time.Now()); err != nil || ok != (key != "ab01") {
			t.Fatal(key, ok, err)
		}
	}
	if state, err := dst.ReadOwned(q); err != nil || !state.Match(1, "head").Held {
		t.Fatal("missing hold")
	}
	if event, err := dst.Receipt(q, "operator", c); err != nil || event.ID != c.ID {
		t.Fatal("missing receipt")
	}
	if held, err := dst.Failure(q, 1, "head", "second"); err != nil || !held {
		t.Fatal("missing failure count")
	}

	t.Setenv("SHUNT_HOLD_POSTGRES", "true")
	t.Setenv("SHUNT_HOLD_ACL", `{"org/repo":{"users":["operator"]}}`)
	client := forge.New("https://example.invalid", "")
	standby, err := openControls(client, "", "", nil, cp, "standby")
	if err != nil {
		t.Fatal(err)
	}
	standby.store.Publish(q, nil)
	op := operation{Queue: q, Command: hold.Command{ID: "route", Action: "hold", Scope: "pr", PR: 7, Reason: "review"}}
	w := httptest.NewRecorder()
	owner, err := openControls(client, "", "", nil, cp, "new")
	if err != nil {
		t.Fatal(err)
	}
	// Simulate a crashed sender without sleeping through the handoff timeout.
	queue, _ := json.Marshal(q)
	abandoned := op.Command
	abandoned.ID = "abandoned"
	data, _ := json.Marshal(hold.Event{Actor: "operator", Command: abandoned})
	if _, err := pg.db.ExecContext(t.Context(), `INSERT INTO shunt_control_requests (queue, request, expires, last_seen, heartbeat_until)
		VALUES ($1, $2, now()+interval '90 seconds', now()-interval '20 seconds', now()+interval '90 seconds')`, queue, data); err != nil {
		t.Fatal(err)
	}
	if err := owner.store.Dispatch(t.Context(), q, func() { t.Error("dispatched abandoned command") }); err != nil {
		t.Fatal(err)
	}

	// A legacy sender replaces an expired slot without touching last_seen.
	legacy := op.Command
	legacy.ID, legacy.Action = "legacy", "invalid"
	payload, _ := json.Marshal(hold.Event{Actor: "operator", Command: legacy})
	if _, err := pg.db.ExecContext(t.Context(), `UPDATE shunt_control_requests SET expires=now() WHERE queue=$1`, queue); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.db.ExecContext(t.Context(), `INSERT INTO shunt_control_requests (queue, request, expires)
		VALUES ($1, $2, now()+interval '25 seconds') ON CONFLICT (queue) DO UPDATE
		SET request=$2, expires=excluded.expires WHERE shunt_control_requests.expires<=now()`, queue, payload); err != nil {
		t.Fatal(err)
	}
	busy := httptest.NewRecorder()
	probe, stop := context.WithTimeout(t.Context(), 2*time.Second)
	defer stop()
	standby.route(probe, busy, q, "operator", op.Command)
	if busy.Code != 503 || !strings.Contains(busy.Body.String(), "queue_busy") {
		t.Fatalf("legacy request replaced: %s", busy.Body)
	}
	dispatched := false
	if err := owner.store.Dispatch(t.Context(), q, func() { dispatched = true }); err != nil || !dispatched {
		t.Fatalf("legacy request skipped: %v", err)
	}
	if _, err := pg.db.ExecContext(t.Context(), `UPDATE shunt_control_requests SET expires=clock_timestamp() WHERE queue=$1`, queue); err != nil {
		t.Fatal(err)
	}

	done := make(chan struct{})
	go func() {
		defer close(done)
		standby.execute(t.Context(), w, "operator", op)
	}()
	aged := false
	for running := true; running; {
		select {
		case <-done:
			running = false
		case <-time.After(50 * time.Millisecond):
			if !aged {
				// Model a slow pass without sleeping through a full lease period.
				var valid bool
				err := pg.db.QueryRowContext(t.Context(), `UPDATE shunt_control_requests
					SET expires=expires-interval '45 seconds', heartbeat_until=expires-interval '45 seconds', last_seen=clock_timestamp()-interval '7 seconds'
					WHERE queue=$1 AND request<>$2 AND code IS NULL
					RETURNING expires>clock_timestamp()`, queue, data).Scan(&valid)
				if err == sql.ErrNoRows {
					continue
				}
				if err != nil || !valid {
					t.Errorf("command expired before owner poll: %v", err)
				}
				aged = true
			}
			var renewed bool
			if err := pg.db.QueryRowContext(t.Context(), `SELECT last_seen>clock_timestamp()-interval '5 seconds'
				FROM shunt_control_requests WHERE queue=$1`, queue).Scan(&renewed); err != nil && err != sql.ErrNoRows {
				t.Fatal(err)
			}
			if !renewed {
				continue
			}
			if err := owner.store.Dispatch(t.Context(), q, func() {
				owner.store.Publish(q, map[string]hold.Batch{})
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if w.Code != 200 {
		t.Fatalf("standby command failed: %d %s", w.Code, w.Body)
	}
	if state, err := dst.ReadOwned(q); err != nil || !state.Match(7, "head").Held || len(state.Holds) != 3 {
		t.Fatalf("missing routed hold: %+v %v", state, err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	op.ID, op.PR = "cancelled", 8
	w = httptest.NewRecorder()
	owner.execute(ctx, w, "operator", op)
	if receipt, err := dst.Lookup(q, "operator", op.ID); err != nil || receipt.ID != "" || w.Code == 200 {
		t.Fatalf("cancelled request committed: %d %v", w.Code, err)
	}

	ctx, cancel = context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	w = httptest.NewRecorder()
	done = make(chan struct{})
	go func() {
		defer close(done)
		standby.execute(ctx, w, "operator", op)
	}()
	for {
		var pending bool
		if err := pg.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT FROM shunt_control_requests
			WHERE code IS NULL AND expires>clock_timestamp())`).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	<-done
	if err := owner.store.Dispatch(t.Context(), q, func() { t.Error("dispatched withdrawn request") }); err != nil || w.Code != 503 {
		t.Fatalf("withdrawal: %d %v", w.Code, err)
	}
}
