package gitops

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestGitCancellationClosesInheritedPipes(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("requires a POSIX shell")
	}
	dir := t.TempDir()
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
	const script = "#!/bin/sh\nsleep 6 &\necho ready >started\nwait\n"
	if err := os.WriteFile(filepath.Join(dir, "git"), []byte(script), 0700); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	cmd := gitCommand(ctx, dir, gitAuth{}, "fetch")
	done := make(chan error, 1)
	go func() {
		_, err := cmd.CombinedOutput()
		done <- err
	}()
	for {
		if _, err := os.Stat(filepath.Join(dir, "started")); err == nil {
			break
		}
		select {
		case err := <-done:
			t.Fatalf("git exited before cancellation: %v", err)
		case <-time.After(10 * time.Millisecond):
		}
	}
	cancel()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("cancelled fetch succeeded")
		}
	case <-time.After(3 * time.Second):
		t.Fatal("git helper still holds the output pipe")
	}
}

func TestExpiredStagingIsNotAConflict(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Nanosecond)
	defer cancel()
	<-ctx.Done()
	s := NewStager(t.TempDir(), "", "", "Test", "test@example.invalid")
	if _, pr, err := s.BuildStaging(ctx, "main", "stage", nil); pr != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("staging timeout: conflict %d, error %v", pr, err)
	}
}
