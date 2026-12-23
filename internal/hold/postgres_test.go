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
	standby, err := sql.Open("pgx", "sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	defer standby.Close()
	take := func(pool *sql.DB, id string) *hold.Store {
		t.Helper()
		if ok, err := postgres.New(pool, "").AcquireLease(ctx, key, id, time.Minute); err != nil || !ok {
			t.Fatalf("acquire: %v %v", ok, err)
		}
		s, err := hold.OpenPostgres(pool, id, 2)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	first := take(db, "first")
	first.MaxTests = 1
	if ok, err := first.Capacity(q, "before", "", map[string]bool{}, time.Now()); err != nil || !ok {
		t.Fatalf("first reservation: %v %v", ok, err)
	}
	reserved, err := first.ActiveReservations()
	if err != nil || len(reserved) != 1 || reserved[0].Queue != q || reserved[0].Branch != "before" {
		t.Fatalf("reservation snapshot: %v %v", reserved, err)
	}
	first.SetWindow(q, map[int]string{1: "head"})
	now := hold.Command{ID: "now", Action: "run_now", Scope: "queue", Reason: "ready", Window: first.Window(q).ID}
	request, err := first.Apply(q, "alice", now)
	if err != nil {
		t.Fatal(err)
	}
	drain := hold.Command{ID: "maintenance", Action: "drain", Scope: "queue", Reason: "maintenance"}
	if _, err := first.Apply(q, "alice", drain); err != nil {
		t.Fatal(err)
	}
	c := hold.Command{ID: "pause", Action: "hold", Scope: "queue", Reason: "review"}
	if _, err := first.Apply(q, "alice", c); err != nil {
		t.Fatal(err)
	}
	other := q
	other.Base = "release"
	releaseKey := key
	releaseKey.Base = other.Base
	if ok, err := leases.AcquireLease(ctx, releaseKey, "first", time.Minute); err != nil || !ok {
		t.Fatal("missing release lease")
	}
	finish, err := first.BeginRelease(other, 7, "head")
	if err != nil || finish == nil {
		t.Fatalf("begin release: %v", err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE shunt_queue_leases SET expires_at = now() WHERE holder_id = 'first'"); err != nil {
		t.Fatal(err)
	}
	second := take(standby, "second")
	second.MaxTests = 1
	if err := first.ReleaseRetired(reserved[0]); err == nil {
		t.Fatal("retired queue released by stale owner")
	}
	stale := reserved[0]
	stale.At = stale.At.Add(-time.Second)
	if err := second.ReleaseRetired(stale); err != nil {
		t.Fatal(err)
	}
	if _, err := first.Capacity(q, "", "", map[string]bool{}, time.Now()); err == nil {
		t.Fatal("old leader released capacity")
	}
	if slots, err := second.Reservations(q); err != nil || len(slots) != 1 || slots["before"].IsZero() {
		t.Fatalf("lost reservation during takeover: %v %v", slots, err)
	}
	if ok, err := second.Capacity(q, "after", "", map[string]bool{"before": true}, time.Now()); err != nil || ok {
		t.Fatalf("duplicated capacity after takeover: %v %v", ok, err)
	}
	if err := second.ReleaseRetired(reserved[0]); err != nil {
		t.Fatal(err)
	}
	if slots, err := second.Reservations(q); err != nil || len(slots) != 0 {
		t.Fatalf("retired slot still reserved: %v %v", slots, err)
	}
	if state, err := second.ReadOwned(q); err != nil || state.Drain == nil || state.Drain.ID != drain.ID {
		t.Fatalf("lost drain: %v %v", state, err)
	}
	drain.Action, drain.ID, drain.IfHold = "resume", "end", "alice/maintenance"
	if _, err := first.Apply(q, "alice", drain); err == nil {
		t.Fatal("old leader resumed the queue")
	}
	if _, err := second.Apply(q, "alice", drain); err != nil {
		t.Fatal(err)
	}
	request.Result = "expired"
	if err := first.Finish(request); err == nil || second.Window(q).ID == now.Window {
		t.Fatal("window survived lease loss")
	}
	if err := second.Finish(request); err != nil {
		t.Fatal(err)
	}
	if ok, err := leases.AcquireLease(ctx, releaseKey, "second", time.Minute); err != nil || !ok {
		t.Fatal("could not transfer release lease")
	}
	finish()
	if _, err := second.Apply(other, "operator", c); err != hold.ErrConflict {
		t.Fatalf("accepted hold across unresolved release: %v", err)
	}
	if state, err := first.Read(q); err != nil || !state.Match(1, "head").Held {
		t.Fatalf("standby cannot see shared hold: %v %v", state, err)
	}
	if _, err := first.BeginRelease(q, 2, "head"); err == nil {
		t.Fatal("stale owner allowed to start release")
	}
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
	if state, err := first.Read(q); err != nil || len(state.Holds) != 0 {
		t.Fatalf("standby did not observe resume: %v %v", state, err)
	}
	peer, err := hold.OpenPostgres(db, "second", 2)
	if err != nil {
		t.Fatal(err)
	}
	c.ID, c.Action = "concurrent", "hold"
	results := make(chan hold.Event, 2)
	for _, replica := range []*hold.Store{second, peer} {
		go func() {
			event, err := replica.Apply(q, "alice", c)
			if err != nil {
				t.Errorf("concurrent replay: %v", err)
			}
			results <- event
		}()
	}
	if a, b := <-results, <-results; a.ID == "" || !a.At.Equal(b.At) {
		t.Fatal("concurrent retries created different decisions")
	}
	if err := standby.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := second.BeginRelease(q, 2, "head"); err == nil {
		t.Fatal("released without storage")
	}
	c.ID, c.Action = "resume-again", "unhold"
	if _, err := second.Apply(q, "alice", c); err == nil {
		t.Fatal("accepted command without storage")
	}
	second = peer
	if state, err := second.Read(q); err != nil || !state.Match(1, "head").Held {
		t.Fatal("hold lost during disconnect")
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
