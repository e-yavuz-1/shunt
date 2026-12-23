package main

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

func TestResolveInterruptedPush(t *testing.T) {
	var visible, running atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
			if running.Load() {
				fmt.Fprint(w, `{"workflow_runs":[{"id":1,"prettyref":"stage-1-1","commit_sha":"tip","status":"running"}],"total_count":1}`)
				return
			}
			fmt.Fprint(w, `{"workflow_runs":[],"total_count":0}`)
		case "/api/v1/repos/o/r/branches/stage-1-1":
			if visible.Load() {
				fmt.Fprint(w, `{"name":"stage-1-1","commit":{"id":"tip"}}`)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case "/api/v1/repos/o/r/branches/main":
			fmt.Fprint(w, `{"name":"main","commit":{"id":"base"}}`)
		default:
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer server.Close()
	s, err := hold.Open(t.TempDir()+"/holds.db", 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.MaxTests = 1
	q := hold.Queue{Owner: "o", Repo: "r", Base: "main"}
	s.Publish(q, map[string]hold.Batch{})
	h := controls{store: s, client: forge.New(server.URL, "bot"), acl: map[string]access{"o/r": {Users: []string{"op"}}}}
	c := hold.Command{ID: "confirm", Scope: "queue", Action: "resolve_stage", Stage: "stage-1-1", Reason: "verified no push or active workflow"}
	if ok, err := s.Reserve(q, c.Stage, "", nil, time.Now().Add(-time.Hour)); err != nil || !ok {
		t.Fatal(ok, err)
	}
	if code, _ := h.apply(t.Context(), q, "op", c); code == 200 {
		t.Fatal("released a preparing stage")
	}
	if err := s.BeginPush(q, c.Stage); err != nil {
		t.Fatal(err)
	}
	denied := func(actor, stage string, want int) {
		t.Helper()
		cmd := c
		cmd.Stage = stage
		if code, value := h.apply(t.Context(), q, actor, cmd); code != want {
			t.Fatalf("got %d %v, want %d", code, value, want)
		}
	}
	denied("op", "unknown", 409)
	denied("guest", c.Stage, 403)
	visible.Store(true)
	denied("op", c.Stage, 409)
	visible.Store(false)
	running.Store(true)
	denied("op", c.Stage, 409)
	running.Store(false)
	s.Publish(q, map[string]hold.Batch{c.Stage: {Members: map[int]string{1: "head"}}})
	denied("op", c.Stage, 409)
	s.Publish(q, map[string]hold.Batch{})
	for range 2 {
		if code, value := h.apply(t.Context(), q, "op", c); code != 200 {
			t.Fatal(code, value)
		}
	}
	state, err := s.Read(q)
	if err != nil || state.Resolved[c.Stage] == "" {
		t.Fatal(state, err)
	}
}

func TestSlowPollKeepsCapacityOrder(t *testing.T) {
	t.Setenv("SHUNT_POLL_INTERVAL", "3m")
	t.Setenv("SHUNT_MAX_ACTIVE_TESTS", "1")
	t.Setenv("SHUNT_HOLD_DB", t.TempDir()+"/holds.db")
	h, err := openControls(forge.New("https://example.org", "bot"), "bot", "", nil, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	defer h.store.Close()
	now := time.Now()
	check := func(repo, branch string, want bool) {
		t.Helper()
		q := hold.Queue{Owner: "o", Repo: repo, Base: "main"}
		if ok, err := h.store.Capacity(q, branch, "", nil, now); err != nil || ok != want {
			t.Fatalf("%s got %v %v", repo, ok, err)
		}
	}
	check("busy", "stage", true)
	check("first", "stage", false)
	now = now.Add(3 * time.Minute)
	check("busy", "", false)
	check("new", "stage", false)
	check("first", "stage", true)
}
