package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestShortFilteredActionPages(t *testing.T) {
	for _, mode := range []string{"runs", "tasks", "required"} {
		t.Run(mode, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "tasks" && r.URL.Path == "/api/v1/repos/o/r/actions/runs" {
					http.NotFound(w, r)
					return
				}
				page := r.URL.Query().Get("page")
				status := "success"
				switch page {
				case "1":
				case "2":
					status = "failure"
				default:
					fmt.Fprint(w, `{"total_count":0,"workflow_runs":[]}`)
					return
				}
				fmt.Fprintf(w, `{"total_count":1,"workflow_runs":[{"id":%[1]s,"index_in_repo":%[1]s,"run_number":%[1]s,"workflow_id":"ci","event":"push","commit_sha":"tip","head_sha":"tip","prettyref":"stage","head_branch":"stage","status":%[2]q}]}`, page, status)
			}))
			defer srv.Close()
			c := New(srv.URL, "")
			if mode == "required" {
				c.cfg.Required, _ = ParseRequiredChecks("ci", "")
			}
			if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "failure" {
				t.Fatalf("gate = %q, %v, want the newer failure", got, err)
			}
		})
	}
}
