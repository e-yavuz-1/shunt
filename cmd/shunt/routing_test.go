package main

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"testing/synctest"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
)

func TestCommentRetarget(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, `{"number":7,"base":{"ref":"release"}}`)
	}))
	defer srv.Close()
	s, err := hold.Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := hold.Queue{Owner: "o", Repo: "r", Base: "release"}
	s.Publish(q, nil)
	h := &controls{store: s, client: forge.New(srv.URL, ""), acl: map[string]access{"o/r": {Users: []string{"operator"}}}}
	w := httptest.NewRecorder()
	h.comment(t.Context(), w, []byte(`{"action":"created","repository":{"full_name":"o/r"},"issue":{"number":7},"pull_request":{"number":7,"base":{"ref":"main"}},"comment":{"id":1,"body":"/shunt drain {\"scope\":\"queue\",\"reason\":\"review\"}","user":{"login":"operator"}},"sender":{"login":"operator"}}`))
	if state, err := s.Read(q); err != nil || state.Drain != nil || w.Code != 409 {
		t.Fatalf("retargeted command: %d %+v %v", w.Code, state, err)
	}
}

type waitingOwner struct {
	driver.Connector
	driver.Conn
	polls int
}

func (o *waitingOwner) Connect(context.Context) (driver.Conn, error) { return o, nil }
func (o *waitingOwner) Close() error                                 { return nil }
func (o *waitingOwner) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return driver.RowsAffected(1), nil
}
func (o *waitingOwner) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	o.polls++
	return nil, sql.ErrNoRows
}

func TestRouteBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		owner := &waitingOwner{}
		h := &controls{db: sql.OpenDB(owner)}
		defer h.db.Close()
		w := httptest.NewRecorder()
		h.route(t.Context(), w, hold.Queue{}, "operator", hold.Command{})
		if w.Code != 503 || owner.polls == 0 || owner.polls > 16 {
			t.Fatalf("status %d after %d queries", w.Code, owner.polls)
		}
	})
}
