package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCommentPageCapWithoutHeaders(t *testing.T) {
	var patched bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPatch && r.URL.Path == "/api/v1/repos/o/r/issues/comments/2" {
			patched = true
			return
		}
		if r.Method != http.MethodGet {
			t.Errorf("unexpected write %s", r.Method)
			return
		}
		switch r.URL.Query().Get("page") {
		case "1":
			fmt.Fprint(w, `[{"id":1,"body":"first"}]`)
		case "2":
			fmt.Fprint(w, `[{"id":2,"body":"marker","user":{"login":"bot"}}]`)
		default:
			fmt.Fprint(w, "[]")
		}
	}))
	err := New(srv.URL, "token").UpsertComment(t.Context(), "o", "r", 1, "marker", "bot", "marker updated")
	srv.Close()
	if err != nil || !patched {
		t.Fatalf("patch=%t err=%v", patched, err)
	}
}
