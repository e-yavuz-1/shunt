package hold

import (
	"path/filepath"
	"testing"
	"time"
)

func TestLimitChangeAllowsRecoveryOnly(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	q := Queue{"org", "repo", "main"}
	now := time.Now()
	s.MaxTests = 1
	if ok, err := s.Capacity(q, "old", "", nil, now); !ok || err != nil {
		t.Fatal(ok, err)
	}
	s.MaxTests = 2
	if slots, err := s.RecoverReservations(q); err != nil || len(slots) != 1 {
		t.Fatal(slots, err)
	}
	if ok, _ := s.Capacity(q, "new", "", map[string]bool{"old": true}, now); ok {
		t.Fatal("admitted with inconsistent limits")
	}
	if _, err := s.Capacity(q, "", "", map[string]bool{}, now); err != nil {
		t.Fatal(err)
	}
	if ok, err := s.Capacity(q, "new", "", nil, now); !ok || err != nil {
		t.Fatal(ok, err)
	}
}

func TestLongCapacityWaitKeepsOrder(t *testing.T) {
	s, err := Open(filepath.Join(t.TempDir(), "holds.db"), 0)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	s.MaxTests = 1
	now := time.Now()
	check := func(repo, branch string, want bool) {
		t.Helper()
		ok, err := s.Capacity(Queue{"org", repo, "main"}, branch, "", map[string]bool{}, now)
		if err != nil || ok != want {
			t.Fatalf("%s %q: got %v, %v, want %v", repo, branch, ok, err, want)
		}
	}
	check("busy", "stage", true)
	check("abandoned", "stage", false)
	check("first", "stage", false)
	now = now.Add(time.Minute)
	check("second", "stage", false)
	check("first", "stage", false)
	now = now.Add(61 * time.Second)
	check("busy", "", false)
	check("second", "stage", false)
	check("first", "stage", true)
	check("first", "", false)
	check("second", "stage", true)
}
