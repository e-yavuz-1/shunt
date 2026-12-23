package engine

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestCancellationWaitsForSiblingWithoutCapacity(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, s, q := holdEngine(t, 0, m)
	drive(e, 1)
	a := e.active[0]
	if _, err := s.Apply(q, "op", hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Cancel: true, Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	p, err := s.TrackCleanup(q, a.stagingBranch, a.stagingSHA, 42, a.members())
	if err != nil {
		t.Fatal(err)
	}
	p.Result = "sent"
	if err := s.Finish(p); err != nil {
		t.Fatal(err)
	}
	e.requeueChangedActive(t.Context(), a)
	var done atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		status := "running"
		if done.Load() {
			status = "success"
		}
		fmt.Fprintf(w, `{"total_count":2,"workflow_runs":[
			{"id":42,"commit_sha":%q,"prettyref":%q,"status":"cancelled"},
			{"id":43,"commit_sha":%q,"prettyref":%q,"status":%q}]}`, a.stagingSHA, a.stagingBranch, a.stagingSHA, a.stagingBranch, status)
	}))
	defer server.Close()
	for i := 1; i <= 2; i++ {
		e = New(e.cfg, forge.New(server.URL, "bot"), m)
		e.now = func() time.Time { return p.At.Add(time.Duration(i) * time.Hour) }
		if err := e.refreshHolds(t.Context()); err != nil {
			t.Fatal(err)
		}
		e.fc = m
		drive(e, 1)
		if len(m.staged) != i {
			t.Fatalf("done=%t staged=%v", done.Load(), m.staged)
		}
		done.Store(true)
	}
	if fmt.Sprint(m.staged) != "[[1 2] [2]]" {
		t.Fatal(m.staged)
	}
}
