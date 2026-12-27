package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func emptyActionPage(w http.ResponseWriter, r *http.Request) bool {
	if r.URL.Query().Get("page") != "2" {
		return false
	}
	fmt.Fprint(w, `{"total_count":0,"workflow_runs":[]}`)
	return true
}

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
				identity := `"commit_sha":"tip","prettyref":"stage","index_in_repo"`
				if mode == "tasks" {
					identity = `"head_sha":"tip","head_branch":"stage","run_number"`
				}
				fmt.Fprintf(w, `{"total_count":1,"workflow_runs":[{"id":%[1]s,%[2]s:%[1]s,"workflow_id":"ci","event":"push","status":%[3]q}]}`, page, identity, status)
			}))
			defer srv.Close()
			c := New(srv.URL, "")
			if mode == "required" {
				var err error
				c.cfg.Required, err = ParseRequiredChecks("ci", "")
				if err != nil {
					t.Fatal(err)
				}
			}
			if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err != nil || got != "failure" {
				t.Fatalf("gate = %q, %v, want the newer failure", got, err)
			}
		})
	}
}
