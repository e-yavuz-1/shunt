package forge

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
)

func TestNoTestingLabelAfterMergeDuringLookup(t *testing.T) {
	var merged atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/repos/o/r/pulls/7":
			fmt.Fprintf(w, `{"state":"open","merged":%t,"head":{"sha":"head"},"base":{"ref":"main"}}`, merged.Load())
		case "/api/v1/repos/o/r/labels":
			merged.Store(true)
			fmt.Fprint(w, `[{"id":1,"name":"testing"}]`)
		default:
			t.Errorf("obsolete write: %s %s", r.Method, r.URL.Path)
		}
	}))
	defer server.Close()
	c := New(server.URL, "")
	c.limiter = newTokenBucket(100, 100)
	names := []string{"testing"}
	if err := c.SyncPRLabels(t.Context(), "o", "r", "main", 7, "head", false, names, names); err != nil {
		t.Fatal(err)
	}
}

func TestLabelCatalogReuse(t *testing.T) {
	var reads, writes atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodPost:
			if writes.Add(1) == 2 {
				w.WriteHeader(http.StatusUnprocessableEntity)
			}
		case strings.HasSuffix(r.URL.Path, "/labels"):
			reads.Add(1)
			fmt.Fprint(w, `[{"id":1,"name":"testing"}]`)
		default:
			fmt.Fprint(w, `{"state":"open","head":{"sha":"head"},"base":{"ref":"main"}}`)
		}
	}))
	defer server.Close()
	c := New(server.URL, "").BackgroundClient()
	c.limiter = newTokenBucket(100, 100)
	names := []string{"testing"}
	for i, repo := range []string{"one", "one", "one", "two"} {
		err := c.SyncPRLabels(t.Context(), "o", repo, "main", i+1, "head", false, names, names)
		if (err != nil) != (i == 1) {
			t.Fatalf("update %d: %v", i, err)
		}
		if got, want := reads.Load(), []int32{1, 1, 2, 3}[i]; got != want {
			t.Fatalf("update %d: got %d catalog reads, want %d", i, got, want)
		}
	}
	missing := []string{"missing"}
	for i := range 3 {
		if err := c.SyncPRLabels(t.Context(), "o", "two", "main", i+5, "head", false, missing, missing); err == nil {
			t.Fatal("missing label should still fail")
		}
	}
	if got := reads.Load(); got != 3 {
		t.Fatalf("missing label caused %d extra catalog reads", got-3)
	}
}

func TestSyncPRLabels(t *testing.T) {
	for _, tc := range []struct {
		name, head string
		merged     bool
		want       []string
		writes     string
		fail       bool
	}{
		{"unchanged", "head", false, []string{"old", "shared"}, "", false},
		{"replace", "head", false, []string{"shared", "new"}, "DELETE /1 POST [5]", false},
		{"partial", "head", false, []string{"shared", "missing", "new"}, "DELETE /1 POST [5]", true},
		{"exclusive", "head", false, []string{"shared", "team/new"}, "DELETE /1", true},
		{"wrong head", "other", true, []string{"new"}, "", true},
		{"cleanup after push", "other", false, nil, "", false},
		{"cancelled", "head", false, nil, "DELETE /1 DELETE /2", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			writes := make(chan string, 10)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/api/v1/repos/o/r/pulls/7":
					fmt.Fprintf(w, `{"state":"open","merged":%t,"head":{"sha":"head"},"base":{"ref":"main"},"labels":[{"id":1,"name":"old"},{"id":2,"name":"shared"},{"id":3,"name":"team/other","exclusive":true}]}`, tc.merged)
				case "/api/v1/repos/o/r/labels":
					if r.URL.Query().Get("page") == "1" {
						_ = json.NewEncoder(w).Encode(make([]label, issuePageLimit))
					} else {
						fmt.Fprint(w, `[{"id":4,"name":"team/new","exclusive":true},{"id":5,"name":"new"}]`)
					}
				case "/api/v1/repos/o/r/issues/7/labels":
					var body struct{ Labels []int64 }
					_ = json.NewDecoder(r.Body).Decode(&body)
					writes <- fmt.Sprint(r.Method, " ", body.Labels)
				default:
					writes <- r.Method + " " + strings.TrimPrefix(r.URL.Path, "/api/v1/repos/o/r/issues/7/labels")
				}
			}))
			defer server.Close()
			c := New(server.URL, "")
			c.limiter = newTokenBucket(100, 100)
			err := c.SyncPRLabels(context.Background(), "o", "r", "main", 7, tc.head, tc.merged, []string{"old", "shared", "new"}, tc.want)
			if (err != nil) != tc.fail {
				t.Fatalf("unexpected sync result: %v", err)
			}
			close(writes)
			var got []string
			for op := range writes {
				got = append(got, op)
			}
			if strings.Join(got, " ") != tc.writes {
				t.Errorf("writes = %v, want %s", got, tc.writes)
			}
		})
	}
}

func TestRepeatedPageStopsListing(t *testing.T) {
	for _, kind := range []string{"labels", "comments", "pulls", "timeline", "latest", "statuses", "runs", "tasks", "repos"} {
		t.Run(kind, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				page := r.URL.Query().Get("page")
				if page != "1" && page != "2" && (page != "3" || kind == "labels") {
					t.Error("requested another page after a repeat")
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				id := 1
				if page == "2" && kind != "labels" {
					id = 2
				}
				size := issuePageLimit
				if kind == "timeline" {
					size = 1
				} else if kind == "tasks" {
					size = taskPageLimit
				}
				rows := make([]map[string]int, size)
				rows[0] = map[string]int{"id": id}
				var body any = rows
				switch kind {
				case "runs", "tasks":
					body = map[string]any{"workflow_runs": rows}
				case "repos":
					body = map[string]any{"data": rows}
				}
				_ = json.NewEncoder(w).Encode(body)
			}))
			defer server.Close()
			c := New(server.URL, "")
			c.limiter = newTokenBucket(100, 100)
			var err error
			ctx := t.Context()
			switch kind {
			case "labels":
				_, err = c.repoLabels(ctx, "/repos/o/r")
			case "comments":
				_, err = c.listIssueComments(ctx, "o", "r", 1)
			case "pulls":
				_, err = c.ListOpenPRs(ctx, "o", "r", "main")
			case "timeline":
				_, err = c.AutomergeState(ctx, "o", "r", 1)
			case "latest":
				_, _, err = c.LatestCommitStatus(ctx, "o", "r", "sha", "queue")
			case "statuses":
				_, err = c.CommitStatuses(ctx, "o", "r", "sha")
			case "runs":
				_, err = c.listActionRuns(ctx, "o", "r", "")
			case "tasks":
				next := actionPages[workflowTask](ctx, c, "/repos/o/r/actions/tasks", taskPageLimit)
				for page := 1; page <= 3 && err == nil; page++ {
					_, err = next()
				}
			case "repos":
				_, err = c.SearchReposByTopic(ctx, "queue")
			}
			if err == nil || !strings.Contains(err.Error(), "repeated page") {
				t.Fatalf("expected pagination error, got %v", err)
			}
		})
	}
}
