package engine

import (
	"testing"
	"testing/synctest"
	"time"
)

func TestRecoveredLabelChecksStaleWaitingHeadAtExpiry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &labelMock{newMock(-1, 1), make(chan string, 4)}
		cfg := Config{Base: "main", QueueLabels: &QueueLabels{Queued: []string{"waiting"}, Merged: []string{"done"}}}
		e := New(cfg, m, m)
		defer e.StopLabels()
		e.labels.restored = map[int]string{1: "head-1"}
		e.readyHeads = map[int]string{1: "head-1"}
		e.labels.track(e.readyHeads, nil)
		e.syncLabels()
		synctest.Wait()
		m.expect(t, "1 head-1 [waiting]")

		// The native merge completed while the open PR scan was unavailable.
		m.prs[1].Merged = true
		time.Sleep(nativeMergeTimeout)
		m.getPRErrors[1] = 1
		e.syncLabels()
		synctest.Wait()
		if e.labels.receipts()[1] != "head-1" {
			t.Fatal("lost release before confirming the stale waiting head")
		}
		e.syncLabels()
		synctest.Wait()
		m.expect(t, "1 head-1 [done]")
		if e.readyHeads[1] != "head-1" {
			t.Fatal("label recovery mutated admission heads")
		}
		e.syncLabels()
		synctest.Wait()
		if len(e.labels.receipts()) != 0 || len(m.updates) != 0 {
			t.Fatal("merged head remained in the label queue")
		}
	})
}

func TestDelayedRestoreNeedsFinalRead(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		m := &labelMock{newMock(-1, 1), make(chan string, 2)}
		cfg := Config{Base: "main", QueueLabels: &QueueLabels{Merged: []string{"done"}}}
		e := New(cfg, m, m)
		defer e.StopLabels()
		e.labels.restored = map[int]string{1: "head-1"}
		e.syncLabels()
		synctest.Wait()
		time.Sleep(nativeMergeTimeout - time.Second)
		release := make(chan struct{})
		m.beforeGetPR = func(int) { <-release }
		e.syncLabels()
		synctest.Wait()
		time.Sleep(time.Second)
		e.syncLabels()
		synctest.Wait()
		close(release)
		synctest.Wait()
		if e.labels.receipts()[1] != "head-1" {
			t.Fatal("pre-expiry read retired the receipt")
		}
		m.prs[1].Merged = true
		e.syncLabels()
		synctest.Wait()
		m.expect(t, "1 head-1 [done]")
	})
}
