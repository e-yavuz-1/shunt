package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestOperatorControls(t *testing.T) {
	var posts atomic.Int32
	var jobsRead atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch path := strings.TrimPrefix(r.URL.Path, "/api/v1"); {
		case path == "/user":
			fmt.Fprintf(w, `{"login":%q}`, strings.TrimPrefix(r.Header.Get("Authorization"), "token "))
		case path == "/repos/o/r/collaborators/o/permission":
			fmt.Fprint(w, `{"permission":"owner"}`)
		case path == "/repos/o/r/collaborators/admin/permission":
			fmt.Fprint(w, `{"permission":"admin"}`)
		case path == "/repos/o/r/collaborators/revoked/permission" && !jobsRead.Load():
			fmt.Fprint(w, `{"permission":"admin"}`)
		case path == "/teams/42/members/member":
			w.WriteHeader(204)
		case strings.Contains(path, "/collaborators/"):
			fmt.Fprint(w, `{"permission":"write"}`)
		case path == "/repos/o/r/actions/runs":
			if r.URL.Query().Get("page") == "2" {
				fmt.Fprint(w, `{"workflow_runs":[]}`)
				return
			}
			fmt.Fprint(w, `{"workflow_runs":[{"id":42,"workflow_id":"test","commit_sha":"tip","prettyref":"stage","trigger_user":{"login":"bot"},"trigger_event":"push","event":"push","status":"running"}]}`)
		case path == "/repos/o/r/actions/runs/42/jobs":
			jobsRead.Store(true)
			fmt.Fprint(w, `[{"run_id":42,"attempt":1}]`)
		case path == "/repos/o/r/actions/runs/42/cancel":
			posts.Add(1)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	s, err := hold.Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	cfg := forge.DefaultConfig()
	cfg.RatePerSecond, cfg.RateBurst = 100, 100
	fc, err := forge.NewWithConfig(srv.URL, "bot", cfg)
	if err != nil {
		t.Fatal(err)
	}
	h := &controls{store: s, client: fc, bot: "bot", workflows: "test"}
	q := hold.Queue{Owner: "o", Repo: "r", Base: "main"}
	sha := strings.Repeat("a", 40)
	s.Publish(q, map[string]hold.Batch{"stage": {SHA: "tip", Members: map[int]string{1: sha}}})
	c := hold.Command{Action: "hold", Scope: "pr", PR: 1, Reason: "review", ID: "one"}
	send := func(actor string, want int) {
		t.Helper()
		body, _ := json.Marshal(operation{Queue: q, Command: c})
		req := httptest.NewRequest("POST", "/api/v1/holds", bytes.NewReader(body))
		if actor != "" {
			req.Header.Set("Authorization", "Bearer "+actor)
		}
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != want || !json.Valid(w.Body.Bytes()) {
			t.Fatalf("%s: %d %s", actor, w.Code, w.Body)
		}
	}
	// A valid operator cannot arm a future batch while the queue is busy.
	req := httptest.NewRequest("POST", "/api/v1/holds", strings.NewReader(
		`{"owner":"o","repo":"r","base":"main","action":"run_now","id":"now","scope":"queue","window":"expired","reason":"ready"}`))
	req.Header.Set("Authorization", "Bearer admin")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != 409 {
		t.Errorf("expired window: %d %s", w.Code, w.Body)
	}
	send("", 401)
	send("writer", 403)
	for _, action := range []string{"explain", "dry_run"} {
		c.Action = action
		send("writer", 403)
		send("admin", 503)
	}
	c.Action = "hold"
	send("o", 200)
	c.PR = 2
	send("admin", 200)
	send("admin", 200)
	c.Reason = "changed"
	send("admin", 409)
	h.acl = map[string]access{"o/r": {Users: []string{"operator"}, Teams: []int{42}}}
	c.PR = 3
	send("member", 200)
	c.PR = 4
	send("operator", 200)
	h.acl["o/r"] = access{Roles: []string{"write"}}
	c.PR = 5
	send("writer", 200)
	c = hold.Command{ID: "two", Action: "cancel_hold", Scope: "sha", PR: 1, SHA: sha, Stage: "stage", Run: 42, Reason: "investigate"}
	h.acl["o/r"] = access{Users: []string{"operator"}}
	send("revoked", 409)
	if got, err := s.Lookup(q, "revoked", c.ID); err != nil || got.ID != "" || posts.Load() != 0 {
		t.Fatalf("revoked operator created cancellation: %+v %v", got, err)
	}
	send("admin", 200)
	send("admin", 200)
	state, err := s.Read(q)
	if err != nil || posts.Load() != 1 || len(state.Holds) != 6 {
		t.Fatalf("duplicate cancellation or missing hold: %d %+v %v", posts.Load(), state, err)
	}
	w = httptest.NewRecorder()
	h.execute(t.Context(), w, "admin", operation{Queue: q, ReceiptID: "two", Command: hold.Command{Action: "status"}})
	var receipt hold.Event
	if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &receipt) != nil || receipt.Result != "sent" || receipt.Run != 42 || posts.Load() != 1 {
		t.Fatalf("missing receipt: %d %s", w.Code, w.Body)
	}
	w = httptest.NewRecorder()
	h.execute(t.Context(), w, "operator", operation{Queue: q, ReceiptID: "two", Command: hold.Command{Action: "status"}})
	if w.Code != 404 {
		t.Fatalf("receipt crossed actors: %d", w.Code)
	}
	c.ID = "conflict"
	send("admin", 409)
	if got, err := s.Lookup(q, "admin", c.ID); err != nil || got.ID != "" || posts.Load() != 1 {
		t.Fatalf("rejected cancellation created receipt: %+v %v", got, err)
	}
	receipt.ID = "missing"
	if err := s.Finish(receipt); err == nil {
		t.Fatal("finished an unknown cancellation")
	}
	c.ID, c.Run = "three", 100
	send("admin", 409)
	c.ID, c.Reason = "four", ""
	send("admin", 400)
}

func TestRejectReplicaLocalHolds(t *testing.T) {
	t.Setenv("SHUNT_POSTGRES_DSN", "sslmode=disable")
	t.Setenv("SHUNT_HOLD_DB", filepath.Join(t.TempDir(), "holds.db"))
	h, err := openControls(forge.New("https://example.org", ""), "", "", nil, nil, "")
	if err == nil {
		if h != nil {
			h.store.Close()
		}
		t.Fatal("replicas could silently diverge on local holds")
	}
}

func TestHoldSettingsRequireStorage(t *testing.T) {
	t.Setenv("SHUNT_HOLD_DB", "")
	t.Setenv("SHUNT_HOLD_POSTGRES", "false")
	t.Setenv("SHUNT_QUARANTINE_FAILURES", "0")
	t.Setenv("SHUNT_HOLD_ACL", "{}")
	if h, err := openControls(nil, "", "", nil, nil, ""); err != nil || h != nil {
		t.Fatalf("disabled: %v %v", h, err)
	}
	for key, value := range map[string]string{
		"SHUNT_HOLD_ACL":                    `{"org/repo":{"roles":["write"]}}`,
		"SHUNT_HOLD_EVENTS_URL":             "https://example.org/hook",
		"SHUNT_HOLD_EVENTS_SECRET":          "unused",
		"SHUNT_MAX_ACTIVE_TESTS":            "2",
		"SHUNT_RETRY_BUDGET":                "1",
		"SHUNT_QUARANTINE_FAILURES":         "2",
		"SHUNT_RUN_NOW_FAILURE":             "bisect",
		"SHUNT_QUARANTINE_RESET_ON_SUCCESS": "true",
	} {
		t.Run(key, func(t *testing.T) {
			t.Setenv(key, value)
			if _, err := openControls(nil, "", "", nil, nil, ""); err == nil {
				t.Fatal("ignored setting without storage")
			}
		})
	}
}

func TestRequireHoldIdentity(t *testing.T) {
	t.Setenv("SHUNT_HOLD_DB", filepath.Join(t.TempDir(), "holds.db"))
	t.Setenv("SHUNT_HOLD_ACL", `{"org/repo":{"users":["operator"]}}`)
	t.Setenv("SHUNT_REQUIRE_IF_HOLD", "true")
	h, err := openControls(forge.New("https://example.invalid", ""), "", "", nil, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	defer h.store.Close()
	q := hold.Queue{Owner: "org", Repo: "repo", Base: "main"}
	h.store.Publish(q, nil)
	send := func(action, id, target string, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		c := hold.Command{Action: action, ID: id, Scope: "queue", Reason: "review", IfHold: target}
		h.execute(t.Context(), w, "operator", operation{Queue: q, Command: c})
		if w.Code != want {
			t.Fatalf("%s: %d %s", id, w.Code, w.Body)
		}
	}
	send("hold", "one", "", 200)
	send("unhold", "resume", "operator/one", 200)
	send("hold", "two", "", 200)
	send("unhold", "late", "", 409)
	send("unhold", "stale", "operator/one", 409)
	send("unhold", "current", "operator/two", 200)
}

func TestCancellationViews(t *testing.T) {
	s, err := hold.Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := hold.Queue{Owner: "o", Repo: "r", Base: "main"}
	h := &controls{store: s, acl: map[string]access{"o/r": {Users: []string{"user"}}}}
	sha := strings.Repeat("a", 40)
	s.Publish(q, map[string]hold.Batch{"stage": {SHA: "tip", Members: map[int]string{1: sha}}})
	c := hold.Command{Action: "cancel_hold", Scope: "sha", ID: "one", Reason: "review", PR: 1, SHA: sha, Stage: "stage", Run: 42}
	e, err := s.ApplySelected(q, "user", c, "tip")
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"unconfirmed", "sent"} {
		for _, op := range []operation{{}, {History: true}, {ReceiptID: c.ID}} {
			w := httptest.NewRecorder()
			op.Queue, op.Action = q, "status"
			h.execute(t.Context(), w, "user", op)
			if w.Code != 200 || !strings.Contains(w.Body.String(), `"result":"`+want+`"`) {
				t.Fatalf("expected %s: %s", want, w.Body)
			}
		}
		if want == "unconfirmed" {
			e.Result = "sent"
			if err := s.Finish(e); err != nil {
				t.Fatal(err)
			}
		}
	}
	var visible atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if visible.Load() && r.URL.Query().Get("page") == "1" {
			fmt.Fprint(w, `{"workflow_runs":[{"id":42,"commit_sha":"tip","status":"running"}],"total_count":1}`)
			return
		}
		if r.Method != http.MethodGet {
			t.Error("unexpected write")
		}
		fmt.Fprint(w, `{"workflow_runs":[],"total_count":0}`)
	}))
	defer srv.Close()
	h.client, err = forge.NewWithConfig(srv.URL, "bot", forge.DefaultConfig())
	if err != nil {
		t.Fatal(err)
	}
	resolve := func(run int64, want int) {
		t.Helper()
		w := httptest.NewRecorder()
		h.execute(t.Context(), w, "user", operation{Queue: q, Command: hold.Command{
			Action: "resolve_cancel", Scope: "queue", ID: "confirm", Reason: "verified stopped", IfHold: "user/one", Run: run,
		}})
		if w.Code != want {
			t.Fatalf("resolve: %d %s", w.Code, w.Body)
		}
	}
	resolve(42, 409)
	state, err := s.Read(q)
	if err != nil || len(state.Pending) != 1 {
		t.Fatal(state, err)
	}
	p := state.Pending[0]
	p.Result = "unknown"
	if err := s.Finish(p); err != nil {
		t.Fatal(err)
	}
	resolve(43, 409)
	visible.Store(true)
	resolve(42, 409)
	visible.Store(false)
	resolve(42, 200)
	resolve(42, 200)
	if err := s.Finish(p); err == nil {
		t.Fatal("accepted stale poll after resolution")
	}
	state, err = s.Read(q)
	if err != nil || len(state.Pending) != 0 || len(state.Holds) != 1 || state.Holds[0].Result != "resolved" {
		t.Fatal(state, err)
	}
}

func TestRunNowFailureConfig(t *testing.T) {
	t.Setenv("SHUNT_HOLD_DB", filepath.Join(t.TempDir(), "holds.db"))
	t.Setenv("SHUNT_RUN_NOW_FAILURE", "ignore")
	if h, err := openControls(forge.New("https://example.org", ""), "", "", nil, nil, ""); err == nil {
		h.store.Close()
		t.Fatal("accepted unknown manual failure policy")
	}
}

func TestRunNowPolicyStatus(t *testing.T) {
	q := hold.Queue{Owner: "o", Repo: "r", Base: "main"}
	t.Setenv("SHUNT_HOLD_ACL", `{"o/r":{"users":["operator"]}}`)
	for value, want := range map[string]string{"": "hold", "bisect": "bisect"} {
		t.Setenv("SHUNT_HOLD_DB", filepath.Join(t.TempDir(), "holds.db"))
		t.Setenv("SHUNT_RUN_NOW_FAILURE", value)
		h, err := openControls(forge.New("https://example.org", ""), "", "", nil, nil, "")
		if err != nil {
			t.Fatal(err)
		}
		h.store.Publish(q, map[string]hold.Batch{})
		w := httptest.NewRecorder()
		h.execute(t.Context(), w, "operator", operation{Queue: q, Command: hold.Command{Action: "status"}})
		h.store.Close()
		var status struct {
			Policy string `json:"run_now_failure"`
		}
		if w.Code != 200 || json.Unmarshal(w.Body.Bytes(), &status) != nil || status.Policy != want {
			t.Fatalf("policy %q: %d %s", value, w.Code, w.Body)
		}
	}
}
