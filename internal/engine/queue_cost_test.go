package engine

import (
	"testing"
	"time"

	"github.com/rbtr/shunt/internal/metrics"
)

func TestQueueCostExcludesPreviousTest(t *testing.T) {
	m := newMock(2, 1, 2)
	c := metrics.New()
	e := New(Config{Owner: "o", Repo: "r", Base: "main", StagingBranch: "stage", Metrics: c}, m, m)
	now := time.Unix(100, 0)
	e.now = func() time.Time { return now }
	for _, elapsed := range []time.Duration{0, 30 * time.Second, 2 * time.Second} {
		now = now.Add(elapsed)
		if err := e.Reconcile(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	assertMetric(t, c, `shunt_cost_seconds_count{owner="o",repo="r",base="main",phase="queue"} 3`)
	assertMetric(t, c, `shunt_cost_seconds_sum{owner="o",repo="r",base="main",phase="queue"} 2`)
}
