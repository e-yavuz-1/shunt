package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestMixedTransitionTimestamps(t *testing.T) {
	const schedule = `{"id":1,"type":"pull_scheduled_merge","created_at":"2026-01-01T00:00:00Z"}`
	const cancel = `{"id":2,"type":"pull_cancel_scheduled_merge"}`
	for _, events := range []string{schedule + "," + cancel, cancel + "," + schedule} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("page") == "1" {
				fmt.Fprintf(w, "[%s]", events)
				return
			}
			fmt.Fprint(w, "[]")
		}))
		state, err := New(srv.URL, "token").AutomergeState(t.Context(), "o", "r", 1)
		srv.Close()
		if err == nil || state.Scheduled {
			t.Errorf("accepted ambiguous transitions %s: %+v, %v", events, state, err)
		}
	}
}

func TestPartialScheduleHistory(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("page") == "1" {
			w.Header().Set("Content-Range", "items 0-0/2")
			w.WriteHeader(http.StatusPartialContent)
			fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
			return
		}
		fmt.Fprint(w, "[]")
	}))
	defer srv.Close()
	state, err := New(srv.URL, "token").AutomergeState(t.Context(), "o", "r", 1)
	if err == nil || state.Scheduled {
		t.Errorf("accepted partial schedule history: %+v, %v", state, err)
	}
}
