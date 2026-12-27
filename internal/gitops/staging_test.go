package gitops

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestBuildStagingVerifiesFetchedHeadAndClassifiesFailures(t *testing.T) {
	// Trace diagnostics must not become part of a SHA or count as unmerged paths.
	t.Setenv("GIT_TRACE", "1")
	t.Setenv("GIT_CONFIG_NOSYSTEM", "1")
	t.Setenv("GIT_CONFIG_GLOBAL", os.DevNull)
	t.Setenv("GIT_CONFIG_COUNT", "0")
	repo := t.TempDir()
	git := func(args ...string) string {
		t.Helper()
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = repo
		cmd.Env = append(os.Environ(), "GIT_TRACE=0")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v: %v: %s", args, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	commit := func(file, value string) string {
		t.Helper()
		if err := os.WriteFile(filepath.Join(repo, file), []byte(value+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		git("add", file)
		git("commit", "-m", value)
		return git("rev-parse", "HEAD")
	}

	git("init", "-b", "main")
	git("config", "user.name", "Test")
	git("config", "user.email", "test@example.invalid")
	root := commit("shared", "original")
	git("checkout", "-b", "feature")
	head := commit("addition", "clean")
	git("update-ref", "refs/pull/7/head", head)
	git("checkout", "-b", "conflicting", root)
	conflict := commit("shared", "change")
	git("update-ref", "refs/pull/8/head", conflict)
	git("checkout", "main")
	base := commit("shared", "base")

	stager := NewStager(repo, "", "", "Test", "test@example.invalid")
	clean := MergedRef{PR: 7, Ref: "refs/pull/7/head", Head: head}
	stage, culprit, err := stager.BuildStaging(t.Context(), "main", "mq/valid", []MergedRef{clean})
	if err != nil || culprit != 0 || stage.Base != base || stage.SHA != git("rev-parse", "mq/valid") {
		t.Fatalf("valid staging: %+v, culprit %d, err %v", stage, culprit, err)
	}
	if got := git("rev-list", "--parents", "-1", stage.SHA); got != stage.SHA+" "+base+" "+head {
		t.Fatalf("unexpected staging parents: %s", got)
	}

	for _, tc := range []struct {
		name    string
		ref     MergedRef
		culprit int
		message string
	}{
		{"changed", MergedRef{PR: 7, Ref: clean.Ref, Head: root}, 0, "cannot verify staged head"},
		{"missing", MergedRef{PR: 9, Ref: "refs/pull/9/head", Head: head}, 0, "fetch pr 9"},
		{"conflict", MergedRef{PR: 8, Ref: "refs/pull/8/head", Head: conflict}, 8, "merge pr 8 conflict"},
		{"signing", clean, 0, "merge pr 7"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.name == "signing" {
				// Fail a clean merge at commit creation, with no unmerged paths.
				t.Setenv("GIT_CONFIG_COUNT", "2")
				t.Setenv("GIT_CONFIG_KEY_0", "commit.gpgSign")
				t.Setenv("GIT_CONFIG_VALUE_0", "true")
				t.Setenv("GIT_CONFIG_KEY_1", "gpg.program")
				t.Setenv("GIT_CONFIG_VALUE_1", filepath.Join(repo, "missing-signer"))
			}
			branch := "mq/" + tc.name
			stage, culprit, err := stager.BuildStaging(t.Context(), "main", branch, []MergedRef{tc.ref})
			if err == nil || !strings.Contains(err.Error(), tc.message) || culprit != tc.culprit || stage != (Staging{}) {
				t.Fatalf("stage %+v, culprit %d, err %v", stage, culprit, err)
			}
			if got := git("branch", "--list", branch); got != "" {
				t.Fatalf("failed staging pushed %s", got)
			}
		})
	}
}
