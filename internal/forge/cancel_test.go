package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestCancelSelectedRun(t *testing.T) {
	var posts atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/actions/runs":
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
