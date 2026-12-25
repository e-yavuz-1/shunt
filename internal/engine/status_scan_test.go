package engine

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestOneStatusScanPerGate(t *testing.T) {
	for _, counted := range []bool{true, false} {
		calls := 0
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			if counted {
				w.Header().Set("X-Total-Count", "3")
			}
			switch r.URL.Query().Get("page") {
			case "1":
				fmt.Fprint(w, `[{"id":1,"context":"ci","status":"success"},{"id":2,"context":"lint","status":"success"}]`)
			case "2":
				fmt.Fprint(w, `[{"id":3,"context":"ci","status":"failure"}]`)
			default:
				fmt.Fprint(w, "[]")
			}
		}))
		g := admissionGate{protection: forge.BranchProtection{EnableStatusCheck: true, StatusCheckContexts: []string{"lint", "ci"}}}
		blocked, _, err := g.blocks(t.Context(), forge.New(srv.URL, "token"), "o", "r", 1, "tip", &forge.AutomergeState{})
		srv.Close()
		want := 3
		if counted {
			want = 2
		}
		if err != nil || !blocked || calls != want {
			t.Errorf("counted=%t blocked=%t calls=%d want=%d err=%v", counted, blocked, calls, want, err)
		}
	}
}

func TestMixedStatusTimes(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Total-Count", "2")
		fmt.Fprint(w, `[{"id":1,"context":"ci","status":"success","created_at":"2026-01-01T00:00:00Z"},{"id":2,"context":"ci","status":"failure"}]`)
	}))
	defer srv.Close()
	_, _, err := forge.New(srv.URL, "token").LatestCommitStatus(t.Context(), "o", "r", "tip", "ci")
	if err == nil {
		t.Fatal("accepted an ambiguous status history")
	}
}

func TestRetryChecksTerminalStatus(t *testing.T) {
	m := newMock(-1, 1)
	m.latestStatus[1] = forge.CommitStatus{Context: "queue", Status: "error", Description: statusDescription("Merge did not complete"), CreatedAt: m.nextEventTime()}
	e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
	e.enqueue([]int{1})
	if started, err := e.startNext(t.Context()); err != nil || started {
		t.Fatalf("restaged a terminal entry: %t %v", started, err)
	}
}
