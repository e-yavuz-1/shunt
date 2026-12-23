package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

func TestGateConfig(t *testing.T) {
	for _, tc := range []struct{ workflows, jobs, alternatives string }{
		{"ci,,lint", "", ""},
		{"", "ci:", ""},
		{"", "build", ""},
		{"", "", "full||fast"},
		{"", "", "full|fast:"},
	} {
		t.Setenv("SHUNT_REQUIRED_WORKFLOWS", tc.workflows)
		t.Setenv("SHUNT_REQUIRED_JOBS", tc.jobs)
		t.Setenv("SHUNT_GATE_ALTERNATIVES", tc.alternatives)
		if _, err := forgeConfigFromEnv(); err == nil {
			t.Errorf("accepted invalid gate %+v", tc)
		}
	}
}

func TestGateChecks(t *testing.T) {
	t.Setenv("SHUNT_FORGE_RATE_BURST", "100")
	t.Setenv("SHUNT_FORGE_RETRY_ATTEMPTS", "0")
	const run = `{"id":2,"index_in_repo":2,"workflow_id":"ci","commit_sha":"tip","prettyref":"stage","event":"push","run_attempt":2,"status":"success"}`
	const job = `{"run_id":2,"attempt":2,"name":"unit","status":"success"}`
	change := func(from, to string) string { return strings.Replace(run, from, to, 1) }
	build := strings.Replace(job, "unit", "build", 1)
	for _, tc := range []struct {
		name, workflows, jobs, alternatives string
		second, rows, want                  string
	}{
		{"required", " ci,ci ", "ci:unit, ci:unit", "", run, job, "success"},
		{"missing", "lint", "", "", run, "", ""},
		{"event", "ci", "", "", change("push", "pull_request"), "", ""},
		{"branch", "ci", "", "", change("stage", "other"), "", ""},
		{"head", "ci", "", "", change("tip", "old"), "", ""},
		{"skipped", "ci", "", "", change("success", "skipped"), "", ""},
		{"failure", "ci", "", "", change("success", "failure"), "", "failure"},
		{"old attempt", "", "ci:unit", "", run, strings.Replace(job, "attempt\":2", "attempt\":1", 1), ""},
		{"wrong run", "", "ci:unit", "", run, strings.Replace(job, "id\":2", "id\":1", 1), ""},
		{"duplicate", "", "ci:unit", "", run, job + "," + job, ""},
		{"skipped job", "", "ci:unit", "", run, strings.Replace(job, "success", "skipped", 1), ""},
		{"fast path", "", "", "full|ci:unit,ci:build", run, job + "," + build, "success"},
		{"partial", "", "", "full|ci:unit,ci:build", run, job, ""},
		{"jobs unavailable", "", "", "ci:unit|base", run, "503", "success"},
		{"jobs unavailable reversed", "", "", "base|ci:unit", run, "503", "success"},
		{"full path", "", "", "base|ci:build", change("success", "failure"), "", "success"},
		{"mandatory", "ci", "", "base|ci:build", change("success", "skipped"), "", ""},
		{"shared jobs", "", "", "ci:missing|ci:unit", run, job, "success"},
		{"both failed", "", "", "base|ci", change("success", "failure"), "", "failure"},
		{"still running", "", "", "base|ci", change("success", "running"), "", ""},
		{"latest skipped", "base", "", "", strings.Replace(change("ci", "base"), "success", "skipped", 1), "", ""},
		{"no attempt", "", "ci:unit", "", change(`"run_attempt":2,`, ""), job, "success"},
		{"independent", "", "", "base|fast", change("success", "failure"), "", "failure"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("SHUNT_REQUIRED_WORKFLOWS", tc.workflows)
			t.Setenv("SHUNT_REQUIRED_JOBS", tc.jobs)
			t.Setenv("SHUNT_GATE_ALTERNATIVES", tc.alternatives)
			cfg, err := forgeConfigFromEnv()
			if err != nil {
				t.Fatal(err)
			}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/repos/o/r/actions/runs":
					row := `{"id":1,"index_in_repo":1,"workflow_id":"base","commit_sha":"tip","prettyref":"stage","event":"push","status":"success"}`
					if tc.name == "both failed" || tc.name == "still running" {
						row = strings.Replace(row, "success", "failure", 1)
					}
					if r.URL.Query().Get("page") == "2" {
						row = tc.second
					}
					fmt.Fprintf(w, `{"total_count":2,"workflow_runs":[%s]}`, row)
				case "/api/v1/repos/o/r/actions/runs/2/jobs":
					if tc.rows == "503" {
						w.WriteHeader(http.StatusServiceUnavailable)
						return
					}
					fmt.Fprintf(w, "[%s]", tc.rows)
				default:
					t.Errorf("unexpected request %s", r.URL)
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			c, err := forge.NewWithConfig(srv.URL, "test", cfg)
			if err != nil {
				t.Fatal(err)
			}
			if got, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err != nil || got != tc.want {
				t.Fatalf("got %q, %v, want %q", got, err, tc.want)
			}
		})
	}
}
