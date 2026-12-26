package gitops

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func TestTraceSubject(t *testing.T) {
	refs := make([]MergedRef, 500)
	for i := range refs {
		refs[i].PR = i + 1
	}
	tr := Trace{Batch: "abc", Number: 1}
	if got := tr.subject(refs[:1]); got != "MQ-abc 1 PR P1" {
		t.Fatal(got)
	}
	tr.Split, tr.Number = 2, 37
	tr.Batch = strings.Repeat("a", 500)
	got := tr.subject(refs)
	if len(got) > 72 || !strings.Contains(got, "500 PRs split 2/2 attempt 37") || !strings.HasSuffix(got, "+497") {
		t.Fatal(got)
	}
	for _, id := range []string{"", "abc\n[skip ci]", "修正", "@team", "fixes #2"} {
		tr.Batch = id
		if got := tr.subject(refs); got != "" {
			t.Fatalf("invalid batch rendered as %q", got)
		}
	}
}

func traceRepository(t testing.TB) (*Stager, func(...string) string) {
	dir := t.TempDir()
	git := func(args ...string) string {
		cmd := exec.CommandContext(t.Context(), "git", args...)
		cmd.Dir = dir
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v: %s", args, out)
		}
		return strings.TrimSpace(string(out))
	}
	git("init", "-b", "base")
	git("config", "user.name", "Tester")
	git("config", "user.email", "test@example.invalid")
	git("commit", "--allow-empty", "-m", "base")
	return NewStager(dir, "", "", "Tester", "test@example.invalid"), git
}

func TestTraceStaging(t *testing.T) {
	stager, git := traceRepository(t)
	base := git("rev-parse", "HEAD")
	git("switch", "-c", "feature")
	if err := os.WriteFile(filepath.Join(stager.remoteURL, "file"), []byte("change"), 0600); err != nil {
		t.Fatal(err)
	}
	git("add", "file")
	git("commit", "-m", "修正 [skip ci] @team")
	head := git("rev-parse", "HEAD")
	git("update-ref", "refs/pull/1/head", head)
	ref := MergedRef{PR: 1, ExpectedSHA: head, Ref: "refs/pull/1/head"}
	for i, want := range []string{"mq: merge PR #1", "MQ-abc 1 PR P1"} {
		tr := Trace{Batch: "abc", Number: 1, Compact: i == 1}
		sha, _, err := stager.BuildStaging(WithTrace(t.Context(), &tr), "base", "", fmt.Sprintf("stage-%d", i), []MergedRef{ref})
		if err != nil {
			t.Fatal(err)
		}
		if tr.BaseSHA != base || tr.TreeSHA != git("rev-parse", "HEAD^{tree}") || tr.TreeSHA != git("rev-parse", sha+"^{tree}") {
			t.Fatalf("incorrect evidence: %+v", tr)
		}
		if got := git("show", "-s", "--format=%P %s", sha); got != base+" "+head+" "+want {
			t.Fatal(got)
		}
	}
	tr := Trace{Batch: "abc", Number: 1, Compact: true}
	if sha, _, err := stager.BuildStaging(WithTrace(t.Context(), &tr), "feature", "", "already", []MergedRef{ref}); err != nil || sha != head {
		t.Fatalf("already included: %s %v", sha, err)
	}
}

func BenchmarkTraceSubject(b *testing.B) {
	for _, size := range []int{1, 44, 500} {
		b.Run(fmt.Sprint(size), func(b *testing.B) {
			refs := make([]MergedRef, size)
			for i := range refs {
				refs[i].PR = i + 1
			}
			tr := Trace{Batch: "abc", Number: 1}
			b.ReportAllocs()
			for b.Loop() {
				tr.subject(refs)
			}
		})
	}
}

func BenchmarkTraceStaging(b *testing.B) {
	for _, n := range []int{1, 3, 10, 44} {
		for _, enabled := range []bool{false, true} {
			b.Run(fmt.Sprintf("members=%d/trace=%t", n, enabled), func(b *testing.B) {
				stager, git := traceRepository(b)
				git("switch", "-c", "feature")
				refs := make([]MergedRef, n)
				for i := range refs {
					git("commit", "--allow-empty", "-m", "change")
					pr := i + 1
					refs[i] = MergedRef{PR: pr, ExpectedSHA: git("rev-parse", "HEAD"), Ref: fmt.Sprintf("refs/pull/%d/head", pr)}
					git("update-ref", refs[i].Ref, refs[i].ExpectedSHA)
				}
				ctx := b.Context()
				if enabled {
					ctx = WithTrace(ctx, &Trace{Batch: "abc", Number: 1, Compact: true})
				}
				b.ReportAllocs()
				i := 0
				for b.Loop() {
					i++
					if _, _, err := stager.BuildStaging(ctx, "base", "", fmt.Sprintf("staging-%d", i), refs); err != nil {
						b.Fatal(err)
					}
				}
			})
		}
	}
}
