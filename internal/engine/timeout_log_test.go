package engine

import (
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/forge"
)

func TestOneTimeoutPerRelease(t *testing.T) {
	m := newMock(-1, 1)
	var log strings.Builder
	e := New(Config{Base: "main", StatusCtx: "queue", Logger: slog.New(slog.NewJSONHandler(&log, nil))}, m, m)
	drive(e, 1)
	m.addPR(2)
	m.prs[2].Head.Sha = m.prs[1].Head.Sha
	m.latestStatus[1] = forge.CommitStatus{Context: "queue", Status: "success", Description: landingSuccessDescription, CreatedAt: time.Now().Add(-2 * nativeMergeTimeout)}
	m.latestStatus[2] = m.latestStatus[1]
	drive(e, 2)
	if strings.Count(log.String(), `"event":"merge_timeout"`) != 1 {
		t.Fatal(log.String())
	}
}
