package forge

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
)

func TestLabelRecoveryRechecksAfterRemoval(t *testing.T) {
	var removed atomic.Bool
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodDelete:
			removed.Store(true)
		case r.Method == http.MethodPost:
			t.Error("label added after head changed")
		case r.URL.Path == "/api/v1/repos/o/r/labels":
			fmt.Fprint(w, `[{"id":2,"name":"testing"}]`)
		case removed.Load():
			fmt.Fprint(w, `{"state":"open","head":{"sha":"next"},"base":{"ref":"main"}}`)
		default:
			fmt.Fprint(w, `{"state":"open","head":{"sha":"head"},"base":{"ref":"main"},"labels":[{"id":1,"name":"queued"}]}`)
		}
	}))
	defer server.Close()
	c := New(server.URL, "")
	c.limiter = newTokenBucket(100, 100)
	if err := c.SyncPRLabels(t.Context(), "o", "r", "main", 7, "head", false, []string{"queued", "testing"}, []string{"testing"}); err != nil || !removed.Load() {
		t.Fatalf("removal failed: %v", err)
	}
}
