package engine

import (
	"context"
	"testing"
)

type failedRerun struct{ *mock }

func (f failedRerun) RunStatusWithTarget(context.Context, string, string, string, string) (string, string, error) {
	return "failure", "latest", nil
}

func TestFinalFailureUsesRecheckedLink(t *testing.T) {
	m := newMock(1, 1)
	e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
	drive(e, 1)
	a := e.active[0]
	m.runURLs[a.stagingSHA] = "first"
	e.fc = failedRerun{m}
	if _, err := e.checkActive(t.Context()); err != nil || a.debugURL != "latest" {
		t.Fatalf("rechecked failure link %q, error %v", a.debugURL, err)
	}
}
