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
	for _, mode := range []string{"runs", "missing link", "required", "tasks", "green rerun", "invalid rerun link"} {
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
					} else if mode == "invalid rerun link" {
						status, link = "success", "file:///report"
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
			if mode == "green rerun" || mode == "invalid rerun link" {
				want = "https://example.org/o/r/actions/runs/3"
				if mode == "invalid rerun link" {
					want = e.commitURL(a.stagingSHA)
				}
				if reads.Load() != 2 || m.nativePending[2] == "" || e.active[0].debugURL != want {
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

func TestCommitLinkOwnership(t *testing.T) {
	const base = "https://public.example.org/code"
	for _, tc := range []struct {
		target string
		owned  bool
	}{
		{base + "/o/r/commit/tip", true},
		{base + "//o/r/commit/tip", true}, // Older versions kept the configured slash.
		{base + "//o/r/commit/other", false},
		{base + "/o//r/commit/tip", false},
	} {
		m := newMock(-1, 1)
		e := New(Config{Owner: "o", Repo: "r", StatusCtx: "queue", PublicURL: base + "/"}, m, m)
		if got := e.publicRunURL("", "tip"); got != base+"/o/r/commit/tip" {
			t.Errorf("unexpected fallback link %q", got)
		}
		pr := *m.prs[1]
		s := forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription, TargetURL: tc.target, CreatedAt: e.now()}
		m.prStatuses[pr.Head.Sha] = []forge.CommitStatus{s}
		if e.ownsSuccess(s, "tip", s.CreatedAt, s.CreatedAt) != tc.owned || e.deliveryMatches(s, "tip", s.CreatedAt) != tc.owned {
			t.Errorf("target %q: want ownership %t", tc.target, tc.owned)
		}
		if err := e.withdrawGrant(t.Context(), pr, "tip"); err != nil || (m.latestStatus(1).Status == "pending") != tc.owned {
			t.Errorf("target %q: withdrawal %v, %v", tc.target, m.statuses, err)
		}
		s.Status, s.Description = "error", statusDescription("Merge did not complete")
		if e.matchesRevocation(s, "tip") != tc.owned {
			t.Errorf("target %q: want revocation %t", tc.target, tc.owned)
		}
	}
}

func TestRestoreLegacyCommitLink(t *testing.T) {
	const base = "https://forge.example.org/git"
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", InstanceURL: base + "/"}, m, m)
	a := &activeBatch{stagingSHA: "tip", debugURL: base + "//o/r/commit/tip"}
	if got := e.restoreBatch(e.snapshotBatch(a), nil).debugURL; got != base+"/o/r/commit/tip" {
		t.Fatalf("restored fallback link = %q", got)
	}
}

func TestRunLinkValidation(t *testing.T) {
	const base = "https://forge.example.org/git"
	const external = "https://ci.example.org/runs/1"
	m := newMock(-1, 1)
	for _, public := range []string{"", base, "https://public.example.org", "https://forge.example.org", base + "/web"} {
		e := New(Config{Owner: "o", Repo: "r", InstanceURL: base, PublicURL: public}, m, m)
		a := &activeBatch{stagingSHA: "tip"}
		root := public
		if root == "" {
			root = base
		}
		for link, want := range map[string]string{
			"https://user@forge.example.org/runs/1": e.commitURL("tip"),
			"file:///report":                        e.commitURL("tip"),
			"//other.example.org/run":               e.commitURL("tip"),
			base + "/o/r/actions/runs/1":            root + "/o/r/actions/runs/1",
			external:                                external,
		} {
			m.runURLs["tip"] = link
			got := e.debugURL(t.Context(), a, forge.RunTarget{}, "failure")
			if got != want {
				t.Errorf("public %q, link %q: got %q, want %q", public, link, got, want)
			}
			for _, saved := range []string{link, got} {
				a.debugURL = saved
				if restored := e.restoreBatch(e.snapshotBatch(a), nil); restored.debugURL != want {
					t.Errorf("public %q, saved %q: restored %q, want %q", public, saved, restored.debugURL, want)
				}
			}
		}
	}
}
