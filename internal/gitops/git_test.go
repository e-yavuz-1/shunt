package gitops

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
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

func TestStagingSkipsUnrelatedBranches(t *testing.T) {
	stager, git := traceRepository(t)
	git("switch", "-c", "stale")
	git("commit", "--allow-empty", "-m", "unrelated")
	stale := git("rev-parse", "HEAD")
	stager.remoteURL = "file://" + stager.remoteURL
	trace := filepath.Join(t.TempDir(), "packets")
	t.Setenv("GIT_TRACE_PACKET", trace)
	if _, _, err := stager.BuildStaging(t.Context(), "base", "", "stage", nil); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(trace)
	if err != nil || !strings.Contains(string(data), "want ") || strings.Contains(string(data), "want "+stale) {
		t.Fatalf("expected only the base branch to be fetched: %v", err)
	}
}

func TestStagingWithGitDiagnostics(t *testing.T) {
	stager, git := traceRepository(t)
	head := git("rev-parse", "HEAD")
	t.Setenv("GIT_TRACE", "1")
	sha, _, err := stager.BuildStaging(t.Context(), "base", "", "stage", []MergedRef{{1, "refs/heads/base", head}})
	if err != nil || sha != head {
		t.Fatalf("expected %q with tracing, got %q: %v", head, sha, err)
	}
}

func TestStackedStagingTrees(t *testing.T) {
	stager, git := traceRepository(t)
	git("switch", "-c", "feature")
	git("commit", "--allow-empty", "-m", "first")
	first := git("rev-parse", "HEAD")
	git("branch", "first")
	git("commit", "--allow-empty", "-m", "second")
	second := git("rev-parse", "HEAD")
	refs := []MergedRef{{2, "refs/heads/feature", second}, {1, "refs/heads/first", first}}
	log := filepath.Join(t.TempDir(), "commands")
	t.Setenv("GIT_TRACE", log)
	sha, _, err := stager.BuildStaging(t.Context(), "base", "", "stage", refs)
	if err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(log)
	if err != nil || strings.Count(string(data), "built-in: git fetch ") != 1 {
		t.Errorf("expected a single fetch for both heads: %v", err)
	}
	trees, err := stager.CommitTrees(t.Context(), sha, []string{second, first})
	if err != nil || len(trees) != 3 || trees[2] != trees[1] {
		t.Fatalf("stacked PR trees = %v, error = %v", trees, err)
	}
}

func TestStagingVerifiesAllHeadsBeforeMerge(t *testing.T) {
	stager, git := traceRepository(t)
	git("switch", "-c", "feature")
	git("commit", "--allow-empty", "-m", "first")
	head := git("rev-parse", "HEAD")
	refs := []MergedRef{{1, "refs/heads/feature", head}, {2, "refs/heads/base", head}}
	log := filepath.Join(t.TempDir(), "commands")
	t.Setenv("GIT_TRACE", log)
	if _, _, err := stager.BuildStaging(t.Context(), "base", "", "stage", refs); err == nil || !strings.Contains(err.Error(), "PR #2 changed") {
		t.Fatalf("expected head change: %v", err)
	}
	data, err := os.ReadFile(log)
	if err != nil || strings.Contains(string(data), "built-in: git merge ") {
		t.Fatalf("unexpected merge before head checks: %v", err)
	}
}

func TestStagingTimeout(t *testing.T) {
	stager, _ := traceRepository(t)
	stager.Timeout = time.Nanosecond
	if _, pr, err := stager.BuildStaging(t.Context(), "base", "", "stage", nil); pr != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("staging timeout: conflict %d, error %v", pr, err)
	}
}

func TestFetchRejectsRefspecs(t *testing.T) {
	for _, ref := range []string{"--upload-pack=x", "refs/heads/a:refs/heads/base", "refs/pull/*/head"} {
		if _, err := fetchHeads(func(...string) (string, error) {
			t.Fatalf("unexpected git call for %q", ref)
			return "", nil
		}, []MergedRef{{Ref: ref}}); err == nil {
			t.Fatalf("accepted refspec %q", ref)
		}
	}
}

func TestStagingSigningFailureIsNotAConflict(t *testing.T) {
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_COUNT", "0")
	stager, git := traceRepository(t)
	git("switch", "-c", "feature")
	git("commit", "--allow-empty", "-m", "feature")
	head := git("rev-parse", "HEAD")
	git("update-ref", "refs/pull/1/head", head)

	t.Setenv("GIT_CONFIG_COUNT", "2")
	t.Setenv("GIT_CONFIG_KEY_0", "commit.gpgSign")
	t.Setenv("GIT_CONFIG_VALUE_0", "true")
	t.Setenv("GIT_CONFIG_KEY_1", "gpg.program")
	t.Setenv("GIT_CONFIG_VALUE_1", filepath.Join(stager.remoteURL, "missing-signer"))
	ref := MergedRef{PR: 1, Ref: "refs/pull/1/head", ExpectedSHA: head}
	sha, pr, err := stager.BuildStaging(t.Context(), "base", "", "stage", []MergedRef{ref})
	if err == nil || !strings.Contains(err.Error(), "merge pr 1:") || pr != 0 || sha != "" {
		t.Fatalf("signing failure: sha %q, conflict %d, error %v", sha, pr, err)
	}
	if git("branch", "--list", "stage") != "" {
		t.Fatal("failed staging pushed a branch")
	}
}

func TestGitCommandAllowsAskpassWhenAmbientConfigDisablesPrompts(t *testing.T) {
	const token = "example"

	home := t.TempDir()
	globalConfig := filepath.Join(home, ".gitconfig")
	if err := os.WriteFile(globalConfig, nil, 0o600); err != nil {
		t.Fatalf("write global git config: %v", err)
	}
	t.Setenv("HOME", home)
	t.Setenv("XDG_CONFIG_HOME", filepath.Join(home, ".config"))
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", globalConfig)
	t.Setenv("GIT_CONFIG_COUNT", "1")
	t.Setenv("GIT_CONFIG_KEY_0", "credential.interactive")
	t.Setenv("GIT_CONFIG_VALUE_0", "never")

	authDir := t.TempDir()
	askpass := filepath.Join(authDir, "askpass.sh")
	if err := os.WriteFile(askpass, []byte(askpassScript), 0o700); err != nil {
		t.Fatalf("write askpass: %v", err)
	}
	tokenFile := filepath.Join(authDir, "token")
	if err := os.WriteFile(tokenFile, []byte(token), 0o600); err != nil {
		t.Fatalf("write token: %v", err)
	}

	cmd := gitCommand(t.Context(), authDir, gitAuth{
		askpass:   askpass,
		user:      "test-user",
		tokenFile: tokenFile,
	}, "credential", "fill")
	cmd.Stdin = strings.NewReader("protocol=https\nhost=example.invalid\n\n")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("git credential fill: %v", err)
	}
	fields := make(map[string]string)
	for _, line := range strings.Split(string(out), "\n") {
		key, value, ok := strings.Cut(line, "=")
		if ok {
			fields[key] = value
		}
	}
	if got := fields["username"]; got != "test-user" {
		t.Fatalf("credential username = %q, want test-user", got)
	}
	if got := fields["password"]; got != token {
		t.Fatal("git credential fill did not return the askpass password")
	}
}

func TestCommitTrees(t *testing.T) {
	dir := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		cmd := gitCommand(t.Context(), dir, gitAuth{}, args...)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %s", args, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-q")
	git("config", "user.name", "test")
	git("config", "user.email", "test@example.org")
	git("commit", "--allow-empty", "-qm", "base")
	base := git("rev-parse", "HEAD")
	var heads []string
	trees := []string{git("rev-parse", "HEAD^{tree}")}
	for _, name := range []string{"one", "two", "three"} {
		git("checkout", "-qb", name, base)
		if err := os.WriteFile(filepath.Join(dir, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
		git("add", name)
		git("commit", "-qm", name)
		heads = append(heads, git("rev-parse", "HEAD"))
	}
	git("checkout", "-qb", "stage", base)
	for _, head := range heads {
		git("merge", "-q", "--no-ff", "-m", "stage", head)
		trees = append(trees, git("rev-parse", "HEAD^{tree}"))
	}
	tip := git("rev-parse", "HEAD")
	st := NewStager("file://"+dir, "", "", "", "")
	got, err := st.CommitTrees(t.Context(), tip, heads)
	if err != nil || !slices.Equal(got, trees) {
		t.Fatalf("staged %v, want %v: %v", got, trees, err)
	}
	got, err = st.CommitTrees(t.Context(), tip, heads[1:])
	if err != nil || !slices.Equal(got, trees[1:]) {
		t.Fatalf("restored suffix %v: %v", got, err)
	}
	git("checkout", "-qb", "native", base)
	git("merge", "-q", "--no-ff", "-m", "native", heads[0])
	got, err = st.CommitTrees(t.Context(), git("rev-parse", "HEAD"), nil)
	if err != nil || !slices.Equal(got, trees[1:2]) {
		t.Fatalf("native %v: %v", got, err)
	}
	if _, err := st.CommitTrees(t.Context(), tip, heads[:2]); err == nil {
		t.Fatal("accepted a different staging parent")
	}
	if _, err := st.CommitTrees(t.Context(), "HEAD", nil); err == nil {
		t.Fatal("accepted a symbolic ref")
	}
}

func TestGitCommandDoesNotInheritServiceSecrets(t *testing.T) {
	for _, name := range []string{"SHUNT_TOKEN", "SHUNT_WEBHOOK_SECRET", "SHUNT_POSTGRES_DSN", "SHUNT_HOLD_EVENTS_SECRET", "SHUNT_OPERATOR_TOKEN", "SHUNT_EXPLAIN_TOKEN"} {
		t.Setenv(name, "example")
		cmd := gitCommand(t.Context(), t.TempDir(), gitAuth{}, "version")
		if slices.Contains(cmd.Env, name+"=example") {
			t.Errorf("git inherited %s", name)
		}
	}
}
