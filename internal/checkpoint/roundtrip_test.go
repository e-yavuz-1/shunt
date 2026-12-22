package checkpoint_test

import (
	"database/sql"
	"encoding/json"
	"fmt"
	"os"
	"testing"
	"strings"

	_ "github.com/jackc/pgx/v5/stdlib"
	cp "github.com/rbtr/shunt/internal/checkpoint"
	"github.com/rbtr/shunt/internal/checkpoint/bolt"
	"github.com/rbtr/shunt/internal/checkpoint/postgres"
)

func TestRoundTrip(t *testing.T) {
	phase := os.Getenv("PHASE")
	if phase == "" {
		t.Skip("integration only")
	}
	ctx := t.Context()
	db, err := sql.Open("pgx", "sslmode=disable")
	if err != nil { t.Fatal(err) }
	defer db.Close()
	pg := postgres.New(db, "")
	if err := pg.ApplyMigrations(ctx); err != nil { t.Fatal(err) }
	local, err := bolt.Open(os.Getenv("RUNNER_TEMP")+"/queue-"+os.Getenv("COPY")+".db")
	if err != nil { t.Fatal(err) }
	defer local.Close()
	for name, store := range map[string]cp.Store{"bolt":local,"postgres":pg} {
		t.Run(name, func(t *testing.T) {
			key := cp.QueueKey{Owner:"org",Repo:"project",Base:"main"}
			s := cp.QueueSnapshot{Key:key, Pending:[][]int{{7,8}}, BaseGeneration:3, StagingSequence:9,
				Active:[]cp.ActiveBatchSnapshot{{StagingBranch:"stage",StagingSHA:"commit",PRs:[]cp.PullRequestSnapshot{{Number:6, HeadSHA:"head"}}}}}
			if phase != "seed" {
				got, found, err := store.LoadQueue(ctx,key)
				if phase=="reopen" && name=="postgres" {
					if err==nil || found || !strings.Contains(err.Error(),"snapshot conflicts with queue columns") {t.Fatalf("expected conflict, got %v %v",found,err)}
					t.Log("legacy conflict blocked",err)
					return
				}
				if err!=nil || !found { t.Fatalf("load: found=%v err=%v",found,err) }
				want:=9
				if phase=="rollback" || phase=="check" {want=10}
				if phase=="reopen" {want=11}
				if got.StagingSequence!=want || got.BaseGeneration!=3 || fmt.Sprint(got.Pending)!="[[7 8]]" || len(got.Active)!=1 || got.Active[0].PRs[0].HeadSHA!="head" { t.Fatalf("expected sequence %d, got %+v",want,got) }
				s=got
				if phase=="check" || phase=="reopen" || phase=="restore" {return}
				s.StagingSequence++
				if phase=="upgrade" {
					if err:=json.Unmarshal([]byte(`{"FormatVersion":2}`),&s);err!=nil {t.Fatal(err)}
				}
			}
			if err:=store.SaveQueue(ctx,s);err!=nil {t.Fatal(err)}
		})
	}
}
