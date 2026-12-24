package gitops

import (
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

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
