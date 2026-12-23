package gitops

import (
	"bytes"
	"fmt"
	"os/exec"
	"strings"
	"syscall"
	"testing"
	"time"
)

func TestLargeTreeCost(t *testing.T) {
	dir := t.TempDir()
	run := func(input, name string, args ...string) string {
		cmd := exec.CommandContext(t.Context(), "git", append([]string{name}, args...)...)
		cmd.Dir = dir
		cmd.Stdin = strings.NewReader(input)
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s: %v: %.200s", name, err, out)
		}
		return strings.TrimSpace(string(out))
	}
	run("", "init", "-q", "-b", "main")
	run("", "config", "user.name", "Benchmark")
	run("", "config", "user.email", "test@example.org")
	var buf bytes.Buffer
	for i := 0; i < 2000; i++ {
		fmt.Fprint(&buf, "commit refs/heads/main\ncommitter Test <test@example.org> 1234567890 +0000\ndata 4\nbase\n")
		if i == 0 {
			for n := 0; n < 10000; n++ {
				fmt.Fprintf(&buf, "M 100644 inline file-%d\ndata 4096\n%04096d\n", n, n)
			}
		}
		fmt.Fprintln(&buf)
	}
	run(buf.String(), "fast-import", "--quiet")
	buf.Reset()
	anchor := run("", "rev-parse", "main")
	run("", "read-tree", anchor)
	stage, native := anchor, anchor
	var heads, merges []string
	for i := 1; i <= 26; i++ {
		blob := run(fmt.Sprint(i), "hash-object", "-w", "--stdin")
		run("", "update-index", "--add", "--cacheinfo", "100644", blob, fmt.Sprintf("change-%d", i))
		tree := run("", "write-tree")
		head := run("head", "commit-tree", tree, "-p", anchor)
		heads = append(heads, head)
		stage = run("stage", "commit-tree", tree, "-p", stage, "-p", head)
		native = run("native", "commit-tree", tree, "-p", native, "-p", head)
		merges = append(merges, native)
		run("", "update-ref", fmt.Sprintf("refs/heads/landed-%d", i), native)
	}
	run("", "update-ref", "refs/heads/staging", stage)
	run("", "repack", "-aq")
	st := NewStager("file://"+dir, "", "", "", "")
	cpu := func() int64 {
		var u syscall.Rusage
		syscall.Getrusage(syscall.RUSAGE_CHILDREN, &u)
		return (u.Utime.Nano()+u.Stime.Nano())/1000000
	}
	for _, filter := range []bool{false, true} {
		run("", "config", "uploadpack.allowFilter", fmt.Sprint(filter))
		for trial := 1; trial <= 3; trial++ {
			start, user := time.Now(), cpu()
			trees, err := st.CommitTrees(t.Context(), stage, heads)
			if err != nil || len(trees) != 27 { t.Fatal(err, len(trees)) }
			base, err := st.CommitTrees(t.Context(), anchor, nil)
			if err != nil || base[0] != trees[0] { t.Fatal("base", err) }
			pre := time.Since(start)
			for i, merge := range merges {
				got, err := st.CommitTrees(t.Context(), merge, nil)
				if err != nil || got[0] != trees[i+1] { t.Fatal("merge", i, err) }
			}
			t.Logf("trees filter=%t trial=%d pre_ms=%d total_ms=%d child_cpu_ms=%d", filter, trial, pre.Milliseconds(), time.Since(start).Milliseconds(), cpu()-user)
		}
	}
}
