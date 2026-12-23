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
