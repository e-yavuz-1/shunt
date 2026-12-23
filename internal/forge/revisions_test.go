package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLiveRevisions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.EscapedPath() {
		case "/api/v1/repos/o/r/branches/release%2Fdev":
			fmt.Fprint(w, `{"name":"release/dev","commit":{"id":"merged"}}`)
		case "/api/v1/repos/o/r/git/commits/merged":
			fmt.Fprint(w, `{"sha":"merged","parents":[{"sha":"base"},{"sha":"other"}]}`)
		default:
			fmt.Fprint(w, `{}`)
		}
	}))
	defer server.Close()
	c := New(server.URL, "")
	if sha, err := c.BranchSHA(t.Context(), "o", "r", "release/dev"); err != nil || sha != "merged" {
		t.Fatalf("tip=%q, err=%v", sha, err)
	}
	if sha, err := c.FirstParent(t.Context(), "o", "r", "merged"); err != nil || sha != "base" {
		t.Fatalf("parent=%q, err=%v", sha, err)
	}
	if _, err := c.BranchSHA(t.Context(), "o", "r", "unknown"); err == nil {
		t.Fatal("accepted missing branch")
	}
	if _, err := c.FirstParent(t.Context(), "o", "r", "unknown"); err == nil {
		t.Fatal("accepted missing parent")
	}
}
