package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestSignedHoldComments(t *testing.T) {
	delivery, disconnect := context.WithCancel(t.Context())
	defer disconnect()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/v1/repos/o/r/pulls/7" {
			// The sender times out while Shunt looks up the target PR.
			disconnect()
			fmt.Fprint(w, `{"number":7,"base":{"ref":"main"}}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	s, err := hold.Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := hold.Queue{Owner: "o", Repo: "r", Base: "main"}
	s.Publish(q, nil)
	h := &controls{store: s, client: forge.New(srv.URL, ""), acl: map[string]access{"o/r": {Users: []string{"operator"}}}}
	hook := webhookConfig{Secret: "test", Controls: h, Comments: true}
	send := func(actor, command string, id int, signed bool, want int) {
		t.Helper()
		body := fmt.Sprintf(`{"action":"created","repository":{"full_name":"o/r"},"issue":{"number":7,"pull_request":{}},"comment":{"id":%d,"body":%q,"user":{"login":%q}},"sender":{"login":%q}}`, id, command, actor, actor)
		r := httptest.NewRequest("POST", "/webhook", strings.NewReader(body))
		if id == 12 {
			r = r.WithContext(delivery)
		}
		r.Header.Set("X-Forgejo-Event", "issue_comment")
		if signed {
			r.Header.Set("X-Forgejo-Signature", webhookSignature(hook.Secret, body))
		}
		w := httptest.NewRecorder()
		hook.handler(w, r)
		if w.Code != want {
			t.Fatalf("status %d: %s", w.Code, w.Body)
		}
	}
	cmd := `/shunt hold {"scope":"pr","reason":"review"}`
	send("operator", cmd, 10, false, 401)
	send("operator", cmd, 12, true, 200)
	send("reader", cmd, 11, true, 403)
	send("operator", cmd, 12, true, 200)
	send("operator", `/shunt unhold {"scope":"pr","reason":"late"}`, 9, true, 409)
	state, _ := s.Read(q)
	if len(state.Holds) != 1 || state.Holds[0].PR != 7 || state.Holds[0].Actor != "operator" {
		t.Fatalf("unexpected hold: %+v", state)
	}
	send("operator", `/shunt unhold {"scope":"pr","reason":"done"}`, 13, true, 200)
	state, _ = s.Read(q)
	if len(state.Holds) != 0 {
		t.Fatal("hold not released")
	}
}

func TestSignedHoldEvents(t *testing.T) {
	var attempts atomic.Int32
	received := make(chan bool, 1)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if attempts.Add(1) == 1 {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var event hold.Event
		received <- json.Unmarshal(b, &event) == nil && event.ID == "one" &&
			r.Header.Get("X-Shunt-Event") == "hold" && r.Header.Get("X-Hub-Signature-256") == "sha256="+webhookSignature("test", string(b))
	}))
	defer srv.Close()
	s, err := hold.Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	startHoldEvents(t.Context(), s, srv.Client(), srv.URL, "test", false)
	s.Notify(hold.Event{Command: hold.Command{ID: "one", Action: "hold"}})
	select {
	case ok := <-received:
		if !ok {
			t.Fatal("wrong signature or payload")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("event not received")
	}
}

func TestRecoverUndeliveredHoldEvent(t *testing.T) {
	received := make(chan string, 2)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var event hold.Event
		if err := json.NewDecoder(r.Body).Decode(&event); err != nil {
			t.Error(err)
		}
		received <- event.ID
	}))
	defer srv.Close()
	path := filepath.Join(t.TempDir(), "holds.db")
	q := hold.Queue{Owner: "org", Repo: "repo", Base: "main"}
	open := func(ctx context.Context) *hold.Store {
		s, err := hold.Open(path, 0)
		if err != nil {
			t.Fatal(err)
		}
		startHoldEvents(ctx, s, srv.Client(), srv.URL, "test", true)
		return s
	}
	stopped, stop := context.WithCancel(t.Context())
	stop()
	s := open(stopped)
	if _, err := s.Apply(q, "operator", hold.Command{ID: "pause", Action: "hold", Scope: "queue", Reason: "review"}); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(t.Context())
	defer s.Close()
	if err := s.Refresh(q, time.Now(), nil); err != nil {
		t.Fatal(err)
	}
	select {
	case id := <-received:
		if id != "pause" {
			t.Fatalf("unexpected event %s", id)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("lost undelivered event on restart")
	}
}
