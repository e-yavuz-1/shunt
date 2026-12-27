package engine

import (
	"context"
	"testing"
)

type gateRerun struct {
	*mock
	polls  int
	status string
}

func (f *gateRerun) RunStatus(context.Context, string, string, string, string) (string, error) {
	f.polls++
	return f.status, nil
}

func (f *gateRerun) RunStatusWithTarget(context.Context, string, string, string, string) (string, string, error) {
	f.polls++
	if f.polls == 1 {
		return f.status, "first", nil
	}
	return f.status, "latest", nil
}

func TestFinalVerdictUsesRecheckedLink(t *testing.T) {
	for _, status := range []string{"failure", "success"} {
		m := newMock(-1, 1)
		e := New(Config{Base: "main", StatusCtx: "queue"}, m, m)
		drive(e, 1)
		a := e.active[0]
		m.runURLs[a.stagingSHA] = "first"
		e.fc = &gateRerun{mock: m, status: status}
		if _, err := e.checkActive(t.Context()); err != nil || a.debugURL != "latest" {
			t.Fatalf("rechecked %s link %q, error %v", status, a.debugURL, err)
		}
	}
}
