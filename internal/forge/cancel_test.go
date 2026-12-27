package forge

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

func TestUncountedCancellationPages(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprint(w, `{"workflow_runs":[{"id":7,"run_attempt":1,"commit_sha":"tip","prettyref":"stage","status":"cancelled"}]}`)
		case "2":
			fmt.Fprint(w, `{"workflow_runs":[{"id":7,"run_attempt":2,"commit_sha":"tip","prettyref":"stage","status":"running"}]}`)
		default:
			fmt.Fprint(w, `{"workflow_runs":[]}`)
		}
	}))
	defer srv.Close()
	got, err := New(srv.URL, "").CancellationResult(t.Context(), "o", "r", "stage", "tip", 7)
	if err != nil || got != "active" {
		t.Fatalf("cancellation = %q, %v, missed active retry", got, err)
	}
}

func TestCancellationResultTracksOriginalAttempt(t *testing.T) {
	first := workflowRun{ID: 5, CommitSHA: "tip", PrettyRef: "stage", Attempt: 1, Status: "cancelled"}
	active, done := first, first
	active.Attempt, active.Status = 2, "running"
	done.Attempt, done.Status = 2, "success"
	legacy := first
	legacy.Attempt = 0
	for _, tc := range []struct {
		runs []workflowRun
		want string
	}{
		{[]workflowRun{first, active}, "active"},
		{[]workflowRun{active, first}, "active"},
		{[]workflowRun{done}, "unknown"},
		{[]workflowRun{done, first}, "cancelled"},
		{[]workflowRun{first, first}, "unknown"},
		{[]workflowRun{legacy}, "cancelled"},
	} {
		c := newRunStatusDualEndpointClient(t, runsResponse{TotalCount: len(tc.runs), WorkflowRuns: tc.runs}, tasksResponse{})
		got, err := c.CancellationResult(t.Context(), "o", "r", "stage", "tip", 5)
		if err != nil || got != tc.want {
			t.Errorf("runs %+v: got %q, %v, want %q", tc.runs, got, err, tc.want)
		}
	}
}

func TestStageBusyTracksDistinctAttempts(t *testing.T) {
	first := workflowRun{ID: 5, IndexInRepo: 3, WorkflowID: "ci", CommitSHA: "tip", PrettyRef: "stage", Event: "push", Attempt: 1, Status: "failure"}
	done, active, legacy := first, first, first
	done.Attempt, done.Status = 2, "cancelled"
	active.Attempt, active.Status = 2, "running"
	legacy.Attempt = 0
	other := done
	other.CommitSHA = "other"
	for _, tc := range []struct {
		runs          []workflowRun
		busy, invalid bool
	}{
		{[]workflowRun{first, done}, false, false},
		{[]workflowRun{active, first}, true, false},
		{[]workflowRun{first, first}, false, true},
		{[]workflowRun{legacy, done}, false, true},
		{[]workflowRun{first, other}, false, true},
	} {
		c := newRunStatusDualEndpointClient(t, runsResponse{TotalCount: len(tc.runs), WorkflowRuns: tc.runs}, tasksResponse{})
		busy, err := c.StageBusy(t.Context(), "o", "r", "stage", "tip")
		if (err != nil) != tc.invalid || busy != tc.busy {
			t.Errorf("runs %+v: busy=%v, err=%v", tc.runs, busy, err)
		}
	}
}

func TestStaleCancellationRequiresPostBudgetBeforeRecording(t *testing.T) {
	c := New("", "")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
			if r.URL.Query().Get("page") == "2" {
				fmt.Fprint(w, `{"workflow_runs":[]}`)
				return
			}
			fmt.Fprint(w, `{"workflow_runs":[{"id":1,"workflow_id":"test","commit_sha":"tip","prettyref":"stage","event":"push","trigger_event":"push","trigger_user":{"login":"bot"},"status":"running"}]}`)
		case "/api/v1/repos/o/r/actions/runs/1/jobs":
			c.setRateLimited(time.Now(), http.Header{"Retry-After": {"60"}})
			fmt.Fprint(w, `[{"run_id":1,"attempt":1}]`)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	c.apiBase = srv.URL + "/api/v1"
	c.limiter = newTokenBucket(100, 100)
	err := c.CancelStaleRuns(t.Context(), "o", "r", "stage", "tip", "bot", "test", func(int64) error {
		t.Error("recorded cancellation while POST was blocked")
		return nil
	})
	if err == nil {
		t.Fatal("missing cooldown error")
	}
}

type cancelTransport func(*http.Request) (*http.Response, error)

func (f cancelTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestCancellationRefreshesStaleEvidence(t *testing.T) {
	for _, scenario := range []string{"waiting", "rerun", "slow authorization"} {
		t.Run(scenario, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				c := &Client{apiBase: "https://example.org", http: &http.Client{}, limiter: newTokenBucket(100, 100)}
				jobs, records, posts := 0, 0, 0
				c.http.Transport = cancelTransport(func(r *http.Request) (*http.Response, error) {
					var body string
					switch r.URL.Path {
					case "/repos/o/r/actions/runs":
						body = `{"workflow_runs":[{"id":1,"workflow_id":"test","commit_sha":"tip","prettyref":"stage","event":"push","trigger_event":"push","trigger_user":{"login":"bot"},"status":"running"}]}`
						if r.URL.Query().Get("page") == "2" {
							body = `{"workflow_runs":[]}`
						}
					case "/repos/o/r/actions/runs/1/jobs":
						jobs++
						attempt := 1
						if jobs == 1 && scenario != "slow authorization" {
							c.limiter = newTokenBucket(0.1, 1)
							c.limiter.tokens = 0
						} else {
							c.limiter = newTokenBucket(100, 100)
							if scenario == "rerun" {
								attempt++
							}
						}
						body = fmt.Sprintf(`[{"run_id":1,"attempt":%d}]`, attempt)
					case "/repos/o/r/actions/runs/1/cancel":
						posts++
					default:
						t.Fatalf("unexpected request %s", r.URL.Path)
					}
					return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(body))}, nil
				})
				err := c.CancelSelectedRun(t.Context(), "o", "r", "stage", "tip", "bot", "test", 1, func() error {
					records++
					if scenario == "slow authorization" {
						time.Sleep(10 * time.Second)
					}
					return nil
				})
				if scenario == "waiting" && (jobs != 2 || records != 1 || posts != 1 || err != nil) ||
					scenario == "rerun" && (jobs != 2 || records != 0 || posts != 0 || err == nil) ||
					scenario == "slow authorization" && (records != 1 || posts != 0 || err == nil) {
					t.Fatalf("jobs=%d records=%d posts=%d err=%v", jobs, records, posts, err)
				}
			})
		})
	}
}

func TestCancelSelectedRun(t *testing.T) {
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
			if r.URL.Query().Get("page") == "2" {
				fmt.Fprint(w, `{"workflow_runs":[]}`)
				return
			}
			fmt.Fprint(w, `{"workflow_runs":[`)
			for i, workflow := range []string{"test", "release", "test", "test"} {
				if i > 0 {
					fmt.Fprint(w, ",")
				}
				fmt.Fprintf(w, `{"id":%d,"workflow_id":%q,"commit_sha":"tip","prettyref":"stage","event":"push","trigger_event":"push","trigger_user":{"login":"bot"},"status":"running"}`, i+1, workflow)
			}
			fmt.Fprint(w, "]}")
		case "/api/v1/repos/o/r/actions/runs/3/jobs":
			fmt.Fprint(w, `[{"run_id":3,"attempt":1}]`)
		case "/api/v1/repos/o/r/actions/runs/4/jobs":
			fmt.Fprint(w, `[{"run_id":4,"attempt":2}]`)
		case "/api/v1/repos/o/r/actions/runs/3/cancel":
			posts.Add(1)
		default:
			t.Errorf("unexpected request %s", r.URL.Path)
		}
	}))
	defer srv.Close()
	c := New(srv.URL, "")
	c.limiter = newTokenBucket(100, 100)
	for _, id := range []int64{0, 2, 3, 4, 99} {
		called := false
		err := c.CancelSelectedRun(t.Context(), "o", "r", "stage", "tip", "bot", "test", id, func() error {
			called = true
			return nil
		})
		if (err == nil) != (id == 3) || called != (id == 3) {
			t.Errorf("run %d: intent=%t err=%v", id, called, err)
		}
	}
	if posts.Load() != 1 {
		t.Fatalf("sent %d requests", posts.Load())
	}
}

func TestCancelRequiresOriginalRunAndCompleteJobs(t *testing.T) {
	for _, tc := range []struct {
		name, key, value string
		attempt          int
	}{
		{"rerun", "", "", 2},
		{"more jobs", "Link", `<?page=2>; rel="next"`, 1},
		{"short page", "X-Total-Count", "2", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/repos/o/r/actions/runs":
					if r.URL.Query().Get("page") == "2" {
						fmt.Fprint(w, `{"workflow_runs":[]}`)
						return
					}
					fmt.Fprintf(w, `{"workflow_runs":[{"id":1,"run_attempt":%d,"workflow_id":"test","commit_sha":"tip","prettyref":"stage","event":"push","trigger_event":"push","trigger_user":{"login":"bot"},"status":"running"}]}`, tc.attempt)
				case "/api/v1/repos/o/r/actions/runs/1/jobs":
					if tc.key != "" {
						w.Header().Set(tc.key, tc.value)
					}
					fmt.Fprint(w, `[{"run_id":1,"attempt":1}]`)
				default:
					t.Errorf("unexpected request %s", r.URL.Path)
				}
			}))
			defer srv.Close()
			c := New(srv.URL, "")
			c.limiter = newTokenBucket(100, 100)
			record := func() error {
				t.Error("recorded cancellation without proof")
				return nil
			}
			if err := c.CancelSelectedRun(t.Context(), "o", "r", "stage", "tip", "bot", "test", 1, record); err == nil {
				t.Error("accepted operator cancellation")
			}
			_ = c.CancelStaleRuns(t.Context(), "o", "r", "stage", "tip", "bot", "test", func(int64) error { return record() })
		})
	}
}
