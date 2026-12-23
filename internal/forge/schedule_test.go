package forge

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestScheduleActorAndHead(t *testing.T) {
	sha := strings.Repeat("a", 40)
	for _, tc := range []struct {
		actor, last string
		want        bool
	}{
		{"alice", "", true},
		{"alice", "null", false},
		{"alice", "empty", false},
		{"bot", "", true},
		{"member", "", true},
		{"offline", "", false},
		{"outsider", "", false},
		{"", "", false},
		{"alice", "pull_cancel_scheduled_merge", false},
		{"alice", "pull_push", false},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if strings.HasSuffix(r.URL.Path, "/teams/7/members/offline") {
				w.WriteHeader(503)
				return
			}
			if strings.HasSuffix(r.URL.Path, "/teams/7/members/member") {
				w.WriteHeader(204)
				return
			}
			if !strings.HasSuffix(r.URL.Path, "/timeline") {
				http.NotFound(w, r)
				return
			}
			if r.URL.Query().Get("page") != "1" {
				switch tc.last {
				case "null":
					fmt.Fprint(w, "null")
				case "empty":
				default:
					fmt.Fprint(w, "[]")
				}
				return
			}
			now := time.Now().UTC()
			events := []timelineComment{{ID: 1, Type: "pull_push", CreatedAt: now, Body: fmt.Sprintf(`{"commit_ids":[%q]}`, sha)},
				{ID: 2, Type: "pull_scheduled_merge", CreatedAt: now}}
			events[1].User.Login = tc.actor
			if strings.HasPrefix(tc.last, "pull_") {
				events = append(events, timelineComment{ID: 3, Type: tc.last, CreatedAt: now})
			}
			_ = json.NewEncoder(w).Encode(events)
		}))
		cfg := DefaultConfig()
		cfg.RatePerSecond, cfg.RateBurst = 100, 100
		cfg.ScheduleActors, _ = ParseScheduleActors(`{"org/app@main":{"users":["alice"],"bots":["bot"],"teams":[7]}}`)
		c, err := NewWithConfig(srv.URL, "test", cfg)
		if err != nil {
			t.Fatal(err)
		}
		state, err := c.ScheduleForBase(t.Context(), "org", "app", "main", 1)
		srv.Close()
		if tc.actor == "offline" || tc.last == "null" || tc.last == "empty" {
			if err == nil || state.Scheduled {
				t.Errorf("%+v: missing schedule evidence treated as a valid decision", tc)
			}
			continue
		}
		if err != nil || state.ForHead(sha) != tc.want || state.ForHead("changed") {
			t.Fatalf("%+v: %+v %v", tc, state, err)
		}
	}
}
