package engine

import "testing"

func TestSpeculativeFailureSupersededBeforeResolution(t *testing.T) {
	m := newMock(-1, 1, 2)
	e := New(Config{Base: "main", StagingBranch: "stage", BisectFanout: 2}, m, m)
	e.enqueue([]int{1}, []int{2})
	drive(e, 1)
	m.beforeRunStatus = func(sha string) {
		m.runStatus = "failure"
		if m.batchOf[sha][0] == 1 {
			m.runStatus = "running"
		}
	}
	drive(e, 1)
	if len(e.active) != 2 || e.active[1].outcome != "failure" {
		t.Fatal("did not cache the speculative result")
	}
	m.beforeRunStatus = nil
	m.runStatus = ""
	m.badPR = 1
	drive(e, 4)
	if !m.bounced[1] || m.bounced[2] || !m.prs[2].Merged {
		t.Fatalf("merged=%v bounced=%v", m.merged, m.bounced)
	}
}
