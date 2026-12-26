package engine

import (
	"slices"
	"testing"

	"github.com/rbtr/shunt/internal/hold"
)

func TestDryRunWaitsForHeldSibling(t *testing.T) {
	m := newMock(1, 1, 2)
	e, store, q := holdEngine(t, 0, m)
	drive(t, e, 3)
	if len(e.active) != 1 || len(e.pending) != 1 || len(e.trees) != 1 {
		t.Fatal("expected one active and one pending split child")
	}
	e.cfg.BisectFanout = 2
	e.publishReport()
	read := store.Report(q)
	batch := func() []int {
		t.Helper()
		raw, err := read(t.Context(), true)
		if err != nil {
			t.Fatal(err)
		}
		return raw.(preview).Batch
	}
	if got := batch(); !slices.Equal(got, []int{2}) {
		t.Fatalf("expected the pending sibling before the hold, got %v", got)
	}
	if _, err := store.Apply(q, "operator", hold.Command{ID: "pause", Action: "hold", Scope: "pr", PR: 1, Reason: "inspect"}); err != nil {
		t.Fatal(err)
	}
	if err := e.refreshHolds(t.Context()); err != nil {
		t.Fatal(err)
	}
	if started, err := e.startNext(t.Context()); err != nil || started {
		t.Fatalf("expected staging to wait for the sibling, started=%t err=%v", started, err)
	}
	if got := batch(); len(got) != 0 {
		t.Fatalf("dry run selected a sibling blocked by the hold: %v", got)
	}
}
