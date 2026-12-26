// Package gitops builds integration ("staging") branches by merging PR head
// refs onto a base branch in a throwaway local clone, shelling out to git.
package gitops

import (
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
	"time"
)

const askpassScript = `#!/bin/sh
case "$1" in
*Username*) printf '%s\n' "$SHUNT_GIT_USER" ;;
*Password*) cat "$SHUNT_GIT_TOKEN_FILE" ;;
*) exit 1 ;;
esac
`

// ErrPush marks a failed push whose remote outcome may be unknown.
var ErrPush = errors.New("push staging")

type Stager struct {
	remoteURL   string // credential-free HTTPS clone URL
	gitUser     string
	gitToken    string
	authorName  string
	authorEmail string
}

func NewStager(remoteURL, gitUser, gitToken, name, email string) *Stager {
	return &Stager{
		remoteURL:   remoteURL,
		gitUser:     gitUser,
		gitToken:    gitToken,
		authorName:  name,
		authorEmail: email,
	}
}

// MergedRef identifies a PR head to merge.
type MergedRef struct {
	PR          int
	Ref         string // e.g. refs/pull/12/head
	ExpectedSHA string // reject a ref that moved after admission
}

type gitAuth struct {
	askpass   string
	user      string
	tokenFile string
}

// BuildStaging creates stagingBranch from base, merges each ref in order, pushes
// it, and returns the resulting SHA. The caller must pass a fresh branch name for
// each attempt. On a merge conflict it returns the offending PR number
// (conflictPR > 0) with an error.
func (s *Stager) BuildStaging(ctx context.Context, base, baseAnchor, stagingBranch string, refs []MergedRef) (sha string, conflictPR int, err error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	parent, err := os.MkdirTemp("", "shunt-stage-")
	if err != nil {
		return "", 0, err
	}
	defer os.RemoveAll(parent)

	dir := parent + "/repo"
	auth, err := s.auth(parent)
	if err != nil {
		return "", 0, err
	}
	run := func(args ...string) (string, error) {
		workDir := dir
		if len(args) > 0 && args[0] == "clone" {
			workDir = parent
		}
		cmd := gitCommand(ctx, workDir, auth, args...)
		out, err := cmd.CombinedOutput()
		return strings.TrimSpace(string(out)), err
	}

	if out, err := run("clone", "--quiet", "--no-tags", "--no-checkout", "--single-branch", "--branch", base, s.remoteURL, dir); err != nil {
		return "", 0, fmt.Errorf("clone: %v: %s", err, out)
	}
	if _, err := run("config", "user.name", s.authorName); err != nil {
		return "", 0, err
	}
	if _, err := run("config", "user.email", s.authorEmail); err != nil {
		return "", 0, err
	}
	startPoint := "origin/" + base
	if baseAnchor != "" {
		startPoint = baseAnchor // pin to the root's immutable base commit
	}
	if out, err := run("checkout", "-B", stagingBranch, startPoint); err != nil {
		return "", 0, fmt.Errorf("checkout base %q: %v: %s", startPoint, err, out)
	}
	trace, _ := ctx.Value(traceKey{}).(*Trace)
	var subject string
	if trace != nil {
		trace.BaseSHA, err = run("rev-parse", "HEAD")
		if err != nil {
			return "", 0, err
		}
		trace.TreeSHA = ""
		if trace.Compact {
			subject = trace.subject(refs)
		}
	}
	for i, r := range refs {
		if out, err := run("fetch", "--quiet", "origin", r.Ref); err != nil {
			return "", 0, fmt.Errorf("fetch pr %d (%s): %w: %s", r.PR, r.Ref, err, out)
		}
		var got, before string
		if r.ExpectedSHA != "" {
			ids, err := run("rev-parse", "FETCH_HEAD", "HEAD")
			if err != nil {
				return "", 0, err
			}
			got, before, _ = strings.Cut(ids, "\n")
			if got != r.ExpectedSHA {
				return "", 0, fmt.Errorf("PR #%d changed during staging", r.PR)
			}
		}
		message := fmt.Sprintf("mq: merge PR #%d", r.PR)
		if subject != "" {
			message = subject
			if i+1 < len(refs) {
				message = fmt.Sprintf("MQ-%.10s part %d/%d", trace.Batch, i+1, len(refs))
			}
		}
		if out, err := run("merge", "--no-ff", "-m", message, "FETCH_HEAD"); err != nil {
			files, checkErr := run("ls-files", "--unmerged")
			if checkErr == nil && files != "" {
				return "", r.PR, fmt.Errorf("merge pr %d conflict: %s", r.PR, out)
			}
			return "", 0, fmt.Errorf("merge pr %d: %w: %s", r.PR, err, out)
		}
		if i > 0 && before != "" {
			after, err := run("rev-parse", "HEAD")
			if err != nil {
				return "", 0, err
			}
			// Git skips an ancestor even with --no-ff. Retain one parent
			// pair per PR so verification can reconstruct the tested prefix.
			if before == after {
				if err := os.WriteFile(dir+"/.git/MERGE_HEAD", []byte(r.ExpectedSHA+"\n"), 0600); err != nil {
					return "", 0, err
				}
				if err := os.WriteFile(dir+"/.git/MERGE_MODE", []byte("no-ff"), 0600); err != nil {
					return "", 0, err
				}
				if out, err := run("commit", "--allow-empty", "-m", message); err != nil {
					return "", 0, fmt.Errorf("record stacked pr %d: %w: %s", r.PR, err, out)
				}
			}
		}
	}
	sha, err = run("rev-parse", "HEAD")
	if err != nil {
		return "", 0, err
	}
	if trace != nil {
		if id, err := run("rev-parse", "HEAD^{tree}"); err == nil && id != sha {
			trace.TreeSHA = id
		}
	}
	if out, err := run("push", "--quiet", "origin", stagingBranch); err != nil {
		return "", 0, fmt.Errorf("%w: %v: %s", ErrPush, err, out)
	}
	return sha, 0, nil
}

func (s *Stager) auth(parent string) (gitAuth, error) {
	askpass := parent + "/askpass.sh"
	tokenFile := parent + "/token"
	if err := os.WriteFile(tokenFile, []byte(s.gitToken), 0600); err != nil {
		return gitAuth{}, err
	}
	if err := os.WriteFile(askpass, []byte(askpassScript), 0700); err != nil {
		return gitAuth{}, err
	}

	return gitAuth{
		askpass:   askpass,
		user:      s.gitUser,
		tokenFile: tokenFile,
	}, nil
}

// CommitTrees reads a native commit or a staging chain, oldest first.
// The first tree precedes the supplied heads. %T reads the tree ID directly from the Git commit object.
func (s *Stager) CommitTrees(ctx context.Context, sha string, heads []string) ([]string, error) {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if _, err := hex.DecodeString(sha); err != nil || len(sha) != 40 && len(sha) != 64 {
		return nil, fmt.Errorf("invalid commit ID")
	}
	dir, err := os.MkdirTemp("", "shunt-trees-")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	auth, err := s.auth(dir)
	if err != nil {
		return nil, err
	}
	run := func(args ...string) ([]byte, error) {
		return gitCommand(ctx, dir, auth, args...).Output()
	}
	format := "sha1"
	if len(sha) == 64 {
		format = "sha256"
	}
	if _, err := run("init", "--bare", "-q", "--object-format="+format); err != nil {
		return nil, err
	}
	// Include one extra generation to retain the oldest merge's parents.
	if _, err := run("fetch", "--quiet", "--no-tags", "--filter=tree:0", fmt.Sprintf("--depth=%d", len(heads)+1), s.remoteURL, sha); err != nil {
		return nil, err
	}
	n := len(heads) + 1
	out, err := run("log", "--first-parent", "--format=%H %T %P", fmt.Sprintf("-%d", n), sha)
	if err != nil {
		return nil, err
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	if len(lines) != n {
		return nil, fmt.Errorf("incomplete staging history")
	}
	trees := make([]string, n)
	for i, line := range lines {
		fields := strings.Fields(line)
		if len(fields) < 2 || fields[0] != sha || fields[1] == sha {
			return nil, fmt.Errorf("missing commit tree")
		}
		if i < len(heads) {
			if len(fields) != 4 || fields[3] != heads[len(heads)-1-i] {
				return nil, fmt.Errorf("unexpected staging parents")
			}
			sha = fields[2]
		}
		trees[n-1-i] = fields[1]
	}
	return trees, nil
}

func gitCommand(ctx context.Context, dir string, auth gitAuth, args ...string) *exec.Cmd {
	// Keep shunt's askpass helper usable when inherited config disables prompts.
	gitArgs := make([]string, 0, len(args)+2)
	gitArgs = append(gitArgs, "-c", "credential.interactive=true")
	gitArgs = append(gitArgs, args...)

	cmd := exec.CommandContext(ctx, "git", gitArgs...)
	isolateGit(cmd)
	cmd.WaitDelay = 2 * time.Second
	cmd.Dir = dir
	cmd.Env = append(filteredEnv(),
		"GIT_HTTP_LOW_SPEED_LIMIT=1",
		"GIT_HTTP_LOW_SPEED_TIME=60",
		"GIT_ASKPASS="+auth.askpass,
		"GIT_TERMINAL_PROMPT=0",
		"SHUNT_GIT_USER="+auth.user,
		"SHUNT_GIT_TOKEN_FILE="+auth.tokenFile,
	)
	return cmd
}

func filteredEnv() []string {
	var out []string
	for _, kv := range os.Environ() {
		if strings.HasPrefix(kv, "SHUNT_EXPLAIN_TOKEN=") ||
			strings.HasPrefix(kv, "SHUNT_TOKEN=") ||
			strings.HasPrefix(kv, "SHUNT_GIT_TOKEN=") ||
			strings.HasPrefix(kv, "SHUNT_GIT_TOKEN_FILE=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}
