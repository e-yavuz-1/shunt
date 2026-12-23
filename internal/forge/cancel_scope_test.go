package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCancellationQueriesOnlyStagedCommit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("head_sha") != "tip" {
			t.Error("requested unrelated workflow history")
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		fmt.Fprint(w, `{"workflow_runs":[{"id":42,"commit_sha":"tip","prettyref":"stage","status":"cancelled","workflow_id":"gate","event":"push","trigger_event":"push","trigger_user":{"login":"bot"}}],"total_count":1}`)
	}))
	defer srv.Close()
	c := New(srv.URL, "bot")
	if status, err := c.CancellationResult(t.Context(), "o", "r", "stage", "tip", 42); err != nil || status != "cancelled" {
		t.Errorf("confirmation: %s, %v", status, err)
	}
	if err := c.CancelStaleRuns(t.Context(), "o", "r", "stage", "tip", "bot", "gate", nil, nil); err != nil {
		t.Errorf("cleanup lookup: %v", err)
	}
}

func TestCleanupRequiresCompleteStageEvidence(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"workflow_runs":[{"id":42,"commit_sha":"tip","prettyref":"stage","status":"cancelled","workflow_id":"gate","event":"push","trigger_event":"push","trigger_user":{"login":"bot"}}]}`)
	}))
	defer srv.Close()
	c := New(srv.URL, "bot")
	if err := c.CancelStaleRuns(t.Context(), "o", "r", "stage", "tip", "bot", "gate", nil, nil); err == nil {
		t.Error("retired stage without a complete run count")
	}
}

func TestStoppedRunDoesNotClearBusyStage(t *testing.T) {
	for _, branch := range []string{"stage", "other"} {
		t.Run(branch, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, `{"workflow_runs":[
					{"id":42,"commit_sha":"tip","prettyref":"stage","status":"cancelled","workflow_id":"gate","event":"push","trigger_event":"push","trigger_user":{"login":"bot"}},
					{"id":43,"commit_sha":"tip","prettyref":%q,"status":"running"}],"total_count":2}`, branch)
			}))
			defer srv.Close()
			c := New(srv.URL, "bot")
			wait := branch == "stage"
			if err := c.CancelStaleRuns(t.Context(), "o", "r", "stage", "tip", "bot", "gate", nil, nil); (err != nil) != wait {
				t.Errorf("cleanup: %v", err)
			}
			if err := c.VerifyMissingRun(t.Context(), "o", "r", "stage", "tip", 44); (err != nil) != wait {
				t.Errorf("purged run: %v", err)
			}
			result, err := c.CancellationResult(t.Context(), "o", "r", "stage", "tip", 42)
			want := "cancelled"
			if wait {
				want = "cancelled_waiting"
			}
			if err != nil || result != want {
				t.Errorf("result=%q, err=%v", result, err)
			}
		})
	}
}
