package engine

import (
	"encoding/json"
	"fmt"
	"testing"
)

func TestContractCapacityAcrossEngines(t *testing.T) {
	m := newMock(-1, 1)
	first, store, _ := holdEngine(t, 0, m)
	store.MaxTests = 1
	cfg := first.cfg
	cfg.Repo = "other"
	n := newMock(-1, 2)
	second := New(cfg, n, n)
	m.runStatus = "running"
	drive(first, 1)
	drive(second, 3)
	if len(m.staged) != 1 || len(n.staged) != 0 {
		t.Fatalf("capacity exceeded: %v %v", m.staged, n.staged)
	}
	m.runStatus = "success"
	drive(first, 3)
	drive(second, 1)
	if fmt.Sprint(n.staged) != "[[2]]" {
		t.Fatalf("slot not released: %v", n.staged)
	}
}

func TestContractDependencyOrder(t *testing.T) {
	m := newMock(-1, 1, 2)
	e, _, _ := holdEngine(t, 0, m)
	if err := json.Unmarshal([]byte(`{"Dependencies":true}`), &e.cfg); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(`{"body":"Depends-On: #2"}`), m.prs[1]); err != nil {
		t.Fatal(err)
	}
	drive(e, 8)
	if fmt.Sprint(m.merged) != "[2 1]" || fmt.Sprint(m.staged) != "[[2] [1]]" {
		t.Fatalf("dependency order: %v %v", m.merged, m.staged)
	}
}
