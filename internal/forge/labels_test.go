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
