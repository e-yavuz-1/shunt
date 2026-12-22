package main

import (
	"encoding/json"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestHoldControlIntegration(t *testing.T) {
	if os.Getenv("SHUNT_FORGE_INTEGRATION") != "1" {
		t.Skip("requires the disposable Forgejo integration repository")
	}
	q := hold.Queue{Owner: os.Getenv("SHUNT_FORGE_OWNER"), Repo: os.Getenv("SHUNT_FORGE_REPO"), Base: os.Getenv("SHUNT_FORGE_BASE")}
	token := os.Getenv("SHUNT_FORGE_TOKEN")
	fc := forge.New(os.Getenv("SHUNT_FORGE_INSTANCE"), token)
	t.Setenv("SHUNT_HOLD_DB", filepath.Join(t.TempDir(), "holds.db"))
	t.Setenv("SHUNT_HOLD_ACL", "{}")
	t.Setenv("SHUNT_QUARANTINE_FAILURES", "0")
	h, err := openControls(fc, "", "", nil, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	defer h.store.Close()
	role, err := fc.Role(t.Context(), q.Owner, q.Repo, q.Owner)
	if err != nil {
		t.Fatal("could not read repository owner permission")
	}
	t.Logf("repository owner permission: %q", role)
	h.store.Publish(q, nil)
	server := httptest.NewServer(newHTTPMux(nil, webhookConfig{Controls: h}))
	defer server.Close()
	t.Setenv("SHUNT_API_URL", server.URL)
	t.Setenv("SHUNT_OPERATOR_TOKEN", token)
	for _, action := range []string{"hold", "holds", "unhold"} {
		op := operation{Queue: q, Command: hold.Command{ID: action, Scope: "queue", Reason: "integration test"}}
		data, err := json.Marshal(op)
		if err != nil {
			t.Fatal(err)
		}
		if err := runControl([]string{action, string(data)}); err != nil {
			t.Fatal(err)
		}
		state, err := h.store.Read(q)
		if err != nil || state.Match(1, "head").Held != (action != "unhold") {
			t.Fatalf("unexpected queue state after %s: %v", action, err)
		}
	}
}
