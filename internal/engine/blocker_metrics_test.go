package engine

import (
	"testing"

	"github.com/rbtr/shunt/internal/forge"
	"github.com/rbtr/shunt/internal/hold"
	"github.com/rbtr/shunt/internal/metrics"
)

func TestQueueBlockerMetrics(t *testing.T) {
	m := newMock(-1, 1)
	c := metrics.New()
	e := New(Config{Owner: "o", Repo: "r", Base: "main", Metrics: c}, m, m)
	check := func(unavailable, exhausted, tree string) {
		t.Helper()
		const labels = `{owner="o",repo="r",base="main"} `
		assertMetric(t, c, "shunt_forge_unavailable"+labels+unavailable)
		assertMetric(t, c, "shunt_gate_exhausted"+labels+exhausted)
		assertMetric(t, c, "shunt_tree_hold"+labels+tree)
	}
	m.listErr = forge.ErrUnavailable
	drive(t, e, 1)
	check("1", "0", "0")
	m.listErr = nil
	m.automerge[1] = false
	drive(t, e, 1)
	check("0", "0", "0")

	e.treeHold = "merge_tree_mismatch: PR #1"
	drive(t, e, 1)
	check("0", "0", "1")
	e.leaseLost()
	const lost = `shunt_lease_lost{owner="o",repo="r",base="main"} `
	assertMetric(t, c, lost+"1")
	e.observeQueue()
	assertMetric(t, c, lost+"0")
	check("0", "0", "1")
	e.treeHold = ""
	e.active = []*activeBatch{{phase: "gate_exhausted"}}
	e.observeQueue()
	check("0", "1", "0")
	e.active = nil
	e.holds.Holds = []hold.Event{{Actor: "system:gate"}}
	e.observeQueue()
	check("0", "1", "0")
	e.holds.Holds = []hold.Event{{Actor: "operator"}}
	e.observeQueue()
	check("0", "0", "0")
}
