package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestBoundaryPages(t *testing.T) {
	for _, mode := range []string{"timeline", "reviews", "review-count", "legacy", "links"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				page := r.URL.Query().Get("page")
				switch mode {
				case "timeline":
					w.Header().Set("X-Total-Count", "1")
					switch page {
					case "1":
						fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
					case "2":
						fmt.Fprint(w, `[{"id":2,"type":"pull_cancel_scheduled_merge"}]`)
					default:
						fmt.Fprint(w, "[]")
					}
				case "reviews", "review-count":
					if mode == "review-count" {
						w.Header().Set("X-Total-Count", "2")
					} else if page == "1" {
						w.Header().Set("Link", `<?page=2>; rel="next"`)
					}
					switch page {
					case "1":
						fmt.Fprint(w, `[{"id":1,"official":true,"state":"APPROVED"}]`)
					case "2":
						fmt.Fprint(w, `[{"id":2,"official":true,"state":"REQUEST_CHANGES"}]`)
					default:
						fmt.Fprint(w, "[]")
					}
				case "legacy", "links":
					if mode == "legacy" {
						w.Header().Set("X-Total-Count", "1")
					} else if page == "1" {
						w.Header().Set("Link", `<?page=2>; rel="next"`)
					}
					switch {
					case page == "1":
						fmt.Fprint(w, `{"workflow_runs":[{"id":1,"workflow_id":"unit","commit_sha":"tip","prettyref":"stage","event":"push","index_in_repo":1,"status":"success"}]}`)
					case mode == "links" && page == "2":
						fmt.Fprint(w, `{"workflow_runs":[{"id":2,"workflow_id":"unit","commit_sha":"tip","prettyref":"stage","event":"push","index_in_repo":2,"status":"failure"}]}`)
					default:
						fmt.Fprint(w, `{"workflow_runs":[]}`)
					}
				}
			}))
			defer server.Close()
			c := New(server.URL, "test")
			c.cfg.StrictPagination = mode == "timeline" || mode == "legacy"
			switch mode {
			case "timeline":
				state, err := c.AutomergeState(t.Context(), "o", "r", 1)
				if err == nil && state.Scheduled {
					t.Error("missed withdrawal under strict pagination")
				}
			case "reviews", "review-count":
				rows, err := c.ListReviews(t.Context(), "o", "r", 1)
				if err != nil || len(rows) != 2 || rows[1].State != "REQUEST_CHANGES" {
					t.Errorf("missed rejection: %v, %v", rows, err)
				}
			case "legacy", "links":
				want := "success"
				if mode == "links" {
					want = "failure"
				}
				status, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage")
				if err != nil || status != want {
					t.Errorf("header-only pagination: got %q, %v, want %q", status, err, want)
				}
			}
		})
	}
}

func TestRejectIncompletePagination(t *testing.T) {
	for _, mode := range []string{"timeline", "runs", "zero-count"} {
		t.Run(mode, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				first := r.URL.Query().Get("page") == "1"
				if first && mode != "zero-count" {
					w.Header().Set("Link", `<?page=2>; rel="next"`)
				}
				switch {
				case mode == "timeline" && first:
					fmt.Fprint(w, `[{"id":1,"type":"pull_scheduled_merge"}]`)
				case mode == "timeline":
					fmt.Fprint(w, "[]")
				case !first:
					fmt.Fprint(w, `{"workflow_runs":[]}`)
				case mode == "zero-count":
					fmt.Fprint(w, `{"total_count":0,"workflow_runs":[{"id":1,"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"status":"success"}]}`)
				default:
					fmt.Fprint(w, `{"workflow_runs":[{"id":1,"commit_sha":"tip","prettyref":"stage","index_in_repo":1,"status":"success"}]}`)
				}
			}))
			defer server.Close()
			c := New(server.URL, "test")
			if mode == "timeline" {
				if state, err := c.AutomergeState(t.Context(), "o", "r", 1); err == nil || state.Scheduled {
					t.Errorf("accepted incomplete timeline: %v, %v", state, err)
				}
			} else if status, err := c.RunStatus(t.Context(), "o", "r", "tip", "stage"); err == nil || status != "" {
				t.Errorf("accepted incomplete action listing: %q, %v", status, err)
			}
		})
	}
}
