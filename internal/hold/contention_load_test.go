package hold_test

import (
	"crypto/sha256"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/checkpoint/postgres"
	"github.com/rbtr/shunt/internal/hold"
)

func TestConcurrentReservations(t *testing.T) {
	const queues, slots, batches = 8, 3, 100
	for _, backend := range []string{"bolt", "postgres"} {
		t.Run(backend, func(t *testing.T) {
			var stores [queues]*hold.Store
			var owners [queues]hold.Queue
			ctx := t.Context()
			for i := range queues {
				q := hold.Queue{Owner: "org", Repo: fmt.Sprintf("project%d", i), Base: "main"}
				owners[i] = q
				if backend == "bolt" {
					if i == 0 {
						s, err := hold.Open(filepath.Join(t.TempDir(), "controls.db"), 0)
						if err != nil {
							t.Fatal(err)
						}
						defer s.Close()
						stores[0] = s
					}
					stores[i] = stores[0]
				} else {
					if os.Getenv("SHUNT_TEST_POSTGRES") != "1" {
						t.Skip("requires a disposable cluster")
					}
					db, err := sql.Open("pgx", "sslmode=disable")
					if err != nil {
						t.Fatal(err)
					}
					defer db.Close()
					cp := postgres.New(db, "")
					if err := cp.ApplyMigrations(ctx); err != nil {
						t.Fatal(err)
					}
					id := fmt.Sprint("owner", i)
					key := checkpoint.QueueKey{Owner: q.Owner, Repo: q.Repo, Base: q.Base}
					if ok, err := cp.AcquireLease(ctx, key, id, 5*time.Minute); !ok || err != nil {
						t.Fatal(ok, err)
					}
					stores[i], err = hold.OpenPostgres(db, id, 0)
					if err != nil {
						t.Fatal(err)
					}
				}
				stores[i].MaxTests, stores[i].RetryBudget = slots, 2
			}
			var wg sync.WaitGroup
			var active, peak, total, tries atomic.Int32
			start := time.Now()
			for i, s := range stores {
				wg.Go(func() {
					q := owners[i]
					for n := 0; n < batches; {
						if time.Since(start) > 3*time.Minute {
							t.Errorf("queue %d stalled after %d", i, n)
							return
						}
						ref := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(q, n))))
						tries.Add(1)
						ok, err := s.Capacity(q, ref, ref, map[string]bool{}, time.Now())
						if err != nil {
							t.Error(err)
							return
						}
						if !ok {
							time.Sleep(2 * time.Millisecond)
							continue
						}
						running := active.Add(1)
						for p := peak.Load(); p < running && !peak.CompareAndSwap(p, running); p = peak.Load() {
						}
						if running > slots {
							t.Errorf("limit exceeded: %d", running)
						}
						time.Sleep(10 * time.Millisecond)
						active.Add(-1)
						if _, err := s.Capacity(q, "", "", map[string]bool{}, time.Now()); err != nil {
							t.Error(err)
							return
						}
						n++
						total.Add(1)
					}
				})
			}
			wg.Wait()
			t.Log("RESULT", backend, total.Load(), peak.Load(), tries.Load(), time.Since(start))
			if total.Load() != queues*batches || active.Load() != 0 {
				t.Error("unfinished work")
			}
			for i, s := range stores {
				if left, err := s.Reservations(owners[i]); err != nil || len(left) != 0 {
					t.Fatal(left, err)
				}
			}
		})
	}
}
