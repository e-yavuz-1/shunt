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

type verdictReader interface {
	RunStatusWithTarget(context.Context, string, string, string, string) (string, string, error)
}

type verdictForge struct {
	*mock
	verdictReader
	headReads int
	rechecked bool
	link      string
}

func (f *verdictForge) RunStatusWithTarget(ctx context.Context, owner, repo, sha, branch string) (string, string, error) {
	if f.headReads > 0 && !f.rechecked {
		f.rechecked = true
		status, err := f.mock.RunStatus(ctx, owner, repo, sha, branch)
		return status, f.link, err
	}
	return f.verdictReader.RunStatusWithTarget(ctx, owner, repo, sha, branch)
}

func TestGateLinkUsesVerdictPoll(t *testing.T) {
	for _, mode := range []string{"runs", "tasks", "missing link"} {
		t.Run(mode, func(t *testing.T) {
			m := newMock(2, 2)
			e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", StatusCtx: "queue"}, m, m)
			if err := e.Reconcile(t.Context()); err != nil {
				t.Fatal(err)
			}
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
				status, link := "failure", runURL
				if reads.Add(1) > 1 {
					status, link = "success", "https://example.org/o/r/actions/runs/3"
				} else if mode == "missing link" {
					link = ""
				}
				identity := `"commit_sha":%q,"prettyref":%q,"index_in_repo"`
				if mode == "tasks" {
					identity = `"head_sha":%q,"head_branch":%q,"run_number"`
				}
				fmt.Fprintf(w, `{"total_count":2,"workflow_runs":[
					{"id":1,%[1]s:1,"workflow_id":"ci","event":"push","status":"success","html_url":"old"},
					{"id":2,%[1]s:2,"workflow_id":"ci","event":"push","status":%[2]q,"html_url":%[3]q}]}`,
					fmt.Sprintf(identity, a.stagingSHA, a.stagingBranch), status, link)
			}))
			defer srv.Close()
			reader, ok := any(forge.New(srv.URL, "")).(verdictReader)
			if !ok {
				t.Fatal("client cannot report verdict and link together")
			}
			m.beforeRunURL = func(string) { t.Error("unexpected separate link lookup") }
			f := &verdictForge{mock: m, verdictReader: reader, link: runURL}
			if mode == "missing link" {
				f.link = ""
			}
			e.fc = f
			m.beforeGetPR = func(int) {
				if reads.Load() > 0 && a.outcome == "" {
					f.headReads++
				}
			}
			wantReads := len(a.prs)
			// Let this batch resolve first. A separate safety recheck can
			// confirm the same failure without fetching a second link.
			if _, err := e.checkActive(t.Context()); err != nil {
				t.Fatal(err)
			}
			if f.headReads != wantReads {
				t.Errorf("post-verdict head reads = %d, want %d", f.headReads, wantReads)
			}
			want := runURL
			if mode == "missing link" {
				want = e.commitURL(a.stagingSHA)
			}
			if reads.Load() != 1 || a.outcome != "failure" || a.debugURL != want {
				t.Fatalf("reads=%d verdict=%s link=%q, want one read and %q", reads.Load(), a.outcome, a.debugURL, want)
			}
		})
	}
}
