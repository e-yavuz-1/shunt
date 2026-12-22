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
	c := New(server.URL, "").LabelClient()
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

func TestRepeatedFullPageStopsListing(t *testing.T) {
	for _, kind := range []string{"labels", "comments"} {
		t.Run(kind, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Query().Get("page") == "3" {
					t.Error("requested another page after a repeat")
					fmt.Fprint(w, "[]")
					return
				}
				_ = json.NewEncoder(w).Encode(make([]struct{}, issuePageLimit))
			}))
			defer server.Close()
			c := New(server.URL, "")
			c.limiter = newTokenBucket(100, 100)
			var err error
			if kind == "labels" {
				_, err = c.repoLabels(t.Context(), "/repos/o/r")
			} else {
				_, err = c.listIssueComments(t.Context(), "o", "r", 1)
			}
			if err == nil || !strings.Contains(err.Error(), "repeated page") {
				t.Fatalf("expected pagination error, got %v", err)
			}
		})
	}
}
