package engine

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
)

type linkForge struct {
	*mock
	client *forge.Client
}

func (f linkForge) RunStatus(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	return f.client.RunStatus(ctx, owner, repo, sha, branch)
}

func (f linkForge) RunTargetURL(ctx context.Context, owner, repo, sha, branch string) (string, error) {
	return f.client.RunTargetURL(ctx, owner, repo, sha, branch)
}

func TestGateLinkUsesVerdictPoll(t *testing.T) {
	for _, mode := range []string{"runs", "missing link", "required", "tasks", "green rerun"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(-1, 2)
			e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", StatusCtx: "queue",
				Policy: Policy{RejectBouncedHeads: true}}, m, m)
			drive(t, e, 1)
			a := e.active[0]
			const runURL = "https://example.org/o/r/actions/runs/2"
			var reads atomic.Int32
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if mode == "tasks" && strings.HasSuffix(r.URL.Path, "/runs") {
					http.NotFound(w, r)
					return
				}
				if r.URL.Query().Get("page") == "2" {
					fmt.Fprint(w, `{"total_count":0,"workflow_runs":[]}`)
					return
				}
				status, link := "success", runURL
				if reads.Add(1) > 1 {
					status, link = "cancelled", "https://example.org/o/r/actions/runs/3"
					if mode == "green rerun" {
						status = "success"
					}
				} else if mode == "missing link" {
					link = ""
				}
				identity := `"commit_sha":%q,"prettyref":%q,"index_in_repo"`
				if mode == "tasks" {
					identity = `"head_sha":%q,"head_branch":%q,"run_number"`
				}
				fmt.Fprintf(w, `{"total_count":2,"workflow_runs":[
					{"id":1,%[1]s:1,"workflow_id":"ci","event":"push","status":"failure","html_url":"old"},
					{"id":2,%[1]s:2,"workflow_id":"ci","event":"push","status":%[2]q,"html_url":%[3]q}]}`,
					fmt.Sprintf(identity, a.stagingSHA, a.stagingBranch), status, link)
			}))
			defer srv.Close()
			cfg := forge.DefaultConfig()
			if mode == "required" {
				var err error
				cfg.Required, err = forge.ParseRequiredChecks("ci", "")
				if err != nil {
					t.Fatal(err)
				}
			}
			client, err := forge.NewWithConfig(srv.URL, "", cfg)
			if err != nil {
				t.Fatal(err)
			}
			e.fc = linkForge{m, client}
			e.pending = [][]int{{1}} // Defer release to isolate the verdict read.
			if _, err := e.checkActive(t.Context()); err != nil {
				t.Fatal(err)
			}
			saved := e.snapshotBatch(a)
			want := runURL
			if mode == "missing link" {
				want = e.commitURL(a.stagingSHA)
			}
			if reads.Load() != 1 || saved.Outcome != "success" || saved.DebugURL != want {
				t.Fatalf("reads=%d verdict=%s link=%q, want one read and %q", reads.Load(), saved.Outcome, saved.DebugURL, want)
			}
			e.active[0] = e.restoreBatch(saved, a.prs)
			e.pending = nil
			if _, err := e.checkActive(t.Context()); err != nil {
				t.Fatal(err)
			}
			if mode == "green rerun" {
				if reads.Load() != 2 || m.nativePending[2] == "" || e.active[0].debugURL != "https://example.org/o/r/actions/runs/3" {
					t.Fatalf("green rerun: reads=%d grants=%v link=%q", reads.Load(), m.nativePending, e.active[0].debugURL)
				}
				return
			}
			if reads.Load() != 2 || m.nativePending[2] != "" || m.latestStatus(2).Status == "success" {
				t.Fatalf("cancelled rerun: reads=%d grants=%v", reads.Load(), m.nativePending)
			}
		})
	}
}
