package engine

import (
	"context"
	"strings"
	"testing"
)

func TestPublicQueueLinks(t *testing.T) {
	const internal = "https://forge.example.org/git"
	const public = "https://public.example.org/code"
	const run = "/o/r/actions/runs/7"
	m := newMock(-1, 1)
	e := New(Config{Owner: "o", Repo: "r", Base: "main", InstanceURL: internal, PublicURL: public, QueueComments: true}, m, m)
	drive(e, 1)
	m.runURLs[e.active[0].stagingSHA] = internal + run
	drive(e, 2)
	for _, bodies := range [][]string{m.queueComments[1], m.comments[1]} {
		got := strings.Join(bodies, "\n")
		if strings.Contains(got, internal) || !strings.Contains(got, public+run) {
			t.Errorf("expected a public run link in %q", got)
		}
	}
}

type finalRunLink struct {
	*mock
	link string
}

func (f finalRunLink) RunStatusWithTarget(context.Context, string, string, string, string) (string, string, error) {
	return "success", f.link, nil
}

func TestRecheckedRunLink(t *testing.T) {
	cfg := Config{Owner: "o", Repo: "r", InstanceURL: "https://forge.example.org/git/", PublicURL: "https://public.example.org/code/"}
	const fallback = "https://public.example.org/code/o/r/commit/tested"
	for link, want := range map[string]string{
		"https://forge.example.org/git/runs/2?job=a#step": "https://public.example.org/code/runs/2?job=a#step",
		"https://ci.example.org/git/runs/2":               "https://ci.example.org/git/runs/2",
		"https://forge.example.org/gitlab/runs/2":         fallback,
		"https://forge.example.org:8443/git/runs/2":       fallback,
		"https://forge.example.org/git/%xx":               fallback,
		"https://public.example.org/code/runs/2":          "https://public.example.org/code/runs/2",
	} {
		m := newMock(-1, 1)
		e := New(cfg, finalRunLink{m, link}, m)
		var got string
		if _, err := e.recheckGate(t.Context(), &activeBatch{stagingSHA: "tested"}, &got); err != nil || got != want {
			t.Errorf("recheck %q: got %q, %v", link, got, err)
		}
	}
}

func TestReleaseTargetWithTrailingSlash(t *testing.T) {
	const base = "https://forge.example.org/git"
	for _, tc := range []struct {
		target string
		owned  bool
	}{
		{base + "/o/r/commit/tested", true},
		{base + "//o/r/commit/tested", true}, // Issued before trimming the configured slash.
		{base + "//o/r/commit/other", false},
		{base + "/o//r/commit/tested", false},
	} {
		m := newMock(-1, 1)
		e := New(Config{Owner: "o", Repo: "r", InstanceURL: base + "/", StatusCtx: "queue"}, m, m)
		if got := e.commitURL("tested"); got != base+"/o/r/commit/tested" {
			t.Errorf("unexpected commit link %q", got)
		}
		if err := e.setQueueStatus(t.Context(), "head-1", "success", landingSuccessDescription, tc.target); err != nil {
			t.Fatal(err)
		}
		if err := e.revokeRelease(t.Context(), 1, "head-1", "tested"); err != nil {
			t.Fatal(err)
		}
		if revoked := m.latestStatus[1].Status == "pending"; revoked != tc.owned {
			t.Errorf("target %q: revoked = %t, want %t", tc.target, revoked, tc.owned)
		}
	}
}

func TestPublicRunLinkAtHostRoot(t *testing.T) {
	const public = "https://forge.example.org"
	e := New(Config{InstanceURL: public + "/git", PublicURL: public}, nil, nil)
	for _, link := range []string{public + "/git/runs/2", public + "/runs/2"} {
		if got := e.publicRunURL(link, "tested"); got != public+"/runs/2" {
			t.Errorf("run link %q became %q", link, got)
		}
	}
}

func TestTerminalCommentLeavesQueueCache(t *testing.T) {
	m := newMock(-1, 1)
	e := New(Config{Base: "main", QueueComments: true}, m, m)
	drive(e, 3)
	if len(e.queueComments) != 0 || len(e.terminalQueueComments) != 0 {
		t.Error("landed PR retained in queue cache")
	}
	updates := m.queueComments[1]
	if len(updates) == 0 || !strings.Contains(updates[len(updates)-1], "Outcome: terminal") {
		t.Fatalf("terminal comment lost: %v", updates)
	}
}

func TestQueueCommentIdentifiesReleasedPR(t *testing.T) {
	m := newMock(-1, 1, 2, 3)
	e := New(Config{Base: "main", QueueComments: true}, m, m)
	for range 2 {
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	for _, n := range []int{1, 2, 3} {
		if got := e.queueComments[n]; got == "" || strings.Contains(got, "released to forge") != (n == 1) {
			t.Errorf("only PR 1 was released, PR %d shows %q", n, got)
		}
	}
}

func TestQueueCommentDuringMergeRecovery(t *testing.T) {
	for _, phase := range []string{"block", "pending"} {
		t.Run(phase, func(t *testing.T) {
			f := &timeoutWriter{mock: newMock(-1, 1), loseBlock: phase == "block"}
			e := timedOutRelease(t, f)
			e.cfg.QueueComments = true
			if phase == "pending" {
				f.failStatusState, f.failStatusCount = "pending", 1
			}
			if err := e.Reconcile(t.Context()); err == nil || f.latestStatus[1].Status != "error" {
				t.Fatalf("expected interrupted recovery after blocking release: %v %v", err, f.statuses)
			}
			if got := e.queueComments[1]; !strings.Contains(got, "recovering from merge timeout") || strings.Contains(got, "released to forge") {
				t.Errorf("misleading recovery status: %s", got)
			}
			if err := e.Reconcile(t.Context()); err != nil || !strings.Contains(e.queueComments[1], "retrying after forge merge recovery") {
				t.Fatalf("expected requeue after recovery: %v %s", err, e.queueComments[1])
			}
		})
	}
}

func TestRunLinksWithoutPublicOverride(t *testing.T) {
	const base = "https://forge.example.org"
	for _, public := range []string{"", base} {
		e := New(Config{Owner: "o", Repo: "r", InstanceURL: base, PublicURL: public}, nil, nil)
		for _, link := range []string{"https://user@forge.example.org/runs/1", "file:///report", "//other.example.org/run"} {
			if e.publicRunURL(link, "tip") != base+"/o/r/commit/tip" {
				t.Error("unsafe run link escaped validation")
			}
		}
		const external = "https://ci.example.org/runs/1"
		if e.publicRunURL(external, "tip") != external {
			t.Error("lost external CI link")
		}
	}
}
