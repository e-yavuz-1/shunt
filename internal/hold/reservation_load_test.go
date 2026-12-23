package hold

import (
	"crypto/sha256"
	"fmt"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestReservationLoad(t *testing.T) {
	for _, retries := range []int{0, 3} {
		s, err := Open(filepath.Join(t.TempDir(), "store.db"), 0)
		if err != nil {
			t.Fatal(err)
		}
		s.MaxTests, s.RetryBudget = 4, retries
		now := time.Now().UTC()
		for i := 0; i < 2000; {
			runtime.GC()
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			start := time.Now()
			for range 100 {
				q := Queue{"org", fmt.Sprint("repo", i%8), "main"}
				key := fmt.Sprintf("%x", sha256.Sum256([]byte(fmt.Sprint(i))))
				if ok, err := s.Capacity(q, key, key, map[string]bool{}, now); !ok || err != nil {
					t.Fatal(i, ok, err)
				}
				if _, err := s.Capacity(q, "", "", map[string]bool{}, now); err != nil {
					t.Fatal(err)
				}
				i++
			}
			elapsed := time.Since(start)
			runtime.ReadMemStats(&after)
			fmt.Println("RESERVE", retries, i, elapsed.Microseconds()/100, (after.TotalAlloc-before.TotalAlloc)/100)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
