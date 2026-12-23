// Package gitops builds integration ("staging") branches by merging PR head
// refs onto a base branch in a throwaway local clone, shelling out to git.
package gitops

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"strings"
)

const askpassScript = `#!/bin/sh
case "$1" in
*Username*) printf '%s\n' "$SHUNT_GIT_USER" ;;
*Password*) cat "$SHUNT_GIT_TOKEN_FILE" ;;
*) exit 1 ;;
esac
`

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
	PR      int
	HeadSHA string
	Ref     string // e.g. refs/pull/12/head
}

type pushKey struct{}

// BeforePush records a durable handoff immediately before the network operation.
func BeforePush(ctx context.Context, mark func() error) context.Context {
	return context.WithValue(ctx, pushKey{}, mark)
}

type baseKey struct{}

// WithBaseSHA records the exact commit checked out before any PR merge.
func WithBaseSHA(ctx context.Context, dst *string) context.Context {
	return context.WithValue(ctx, baseKey{}, dst)
}

type gitAuth struct {
	askpass   string
	user      string
	tokenFile string
}

// ErrBeforePush marks failures that cannot have started a remote workflow.
var ErrBeforePush = errors.New("staging failed before push")

// BuildStaging creates stagingBranch from base, merges each ref in order, pushes
// it, and returns the resulting SHA. The caller must pass a fresh branch name for
// each attempt. On a merge conflict it returns the offending PR number
// (conflictPR > 0) with an error.
func (s *Stager) BuildStaging(ctx context.Context, base, stagingBranch string, refs []MergedRef) (sha string, conflictPR int, err error) {
	pushing := false
	defer func() {
		if err != nil && !pushing {
			err = fmt.Errorf("%w: %w", ErrBeforePush, err)
		}
	}()
	parent, err := os.MkdirTemp("", "shunt-stage-")
	if err != nil {
		return "", 0, err
	}
	defer os.RemoveAll(parent)

	dir := parent + "/repo"
	askpass := parent + "/askpass.sh"
	tokenFile := parent + "/token"
	if err := os.WriteFile(tokenFile, []byte(s.gitToken), 0600); err != nil {
		return "", 0, err
	}
	if err := os.WriteFile(askpass, []byte(askpassScript), 0700); err != nil {
		return "", 0, err
	}

	auth := gitAuth{
		askpass:   askpass,
		user:      s.gitUser,
		tokenFile: tokenFile,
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

	if out, err := run("clone", "--quiet", "--no-tags", s.remoteURL, dir); err != nil {
		return "", 0, fmt.Errorf("clone: %v: %s", err, out)
	}
	if _, err := run("config", "user.name", s.authorName); err != nil {
		return "", 0, err
	}
	if _, err := run("config", "user.email", s.authorEmail); err != nil {
		return "", 0, err
	}
	if out, err := run("checkout", "-B", stagingBranch, "origin/"+base); err != nil {
		return "", 0, fmt.Errorf("checkout base %q: %v: %s", base, err, out)
	}
	trace, _ := ctx.Value(traceKey{}).(*Trace)
	dst, _ := ctx.Value(baseKey{}).(*string)
	var subject string
	if dst != nil || trace != nil {
		baseSHA, err := run("rev-parse", "HEAD")
		if err != nil {
			return "", 0, fmt.Errorf("read staging base: %w", err)
		}
		if dst != nil {
			*dst = baseSHA
		}
		if trace != nil {
			trace.BaseSHA, trace.TreeSHA = baseSHA, ""
			if trace.Compact {
				subject = trace.subject(refs)
			}
		}
	}
	for i, r := range refs {
		if out, err := run("fetch", "--quiet", "origin", r.Ref); err != nil {
			return "", 0, fmt.Errorf("fetch pr %d (%s): %v: %s", r.PR, r.Ref, err, out)
		}
		if head, err := run("rev-parse", "FETCH_HEAD"); err != nil || head != r.HeadSHA {
			return "", 0, fmt.Errorf("unexpected head for PR #%d: got %q, want %q", r.PR, head, r.HeadSHA)
		}
		message := fmt.Sprintf("mq: merge PR #%d", r.PR)
		if subject != "" {
			message = subject
			if i+1 < len(refs) {
				message = fmt.Sprintf("MQ-%.10s part %d/%d", trace.Batch, i+1, len(refs))
			}
		}
		if out, err := run("merge", "--no-ff", "-m", message, "FETCH_HEAD"); err != nil {
			if files, diffErr := run("diff", "--name-only", "--diff-filter=U"); diffErr != nil || files == "" {
				return "", 0, fmt.Errorf("merge pr %d: %w: %s", r.PR, err, out)
			}
			return "", r.PR, fmt.Errorf("merge pr %d conflict: %s", r.PR, out)
		}
	}
	sha, err = run("rev-parse", "HEAD")
	if err != nil {
		return "", 0, err
	}
	if trace != nil {
		if id, err := run("rev-parse", "HEAD^{tree}"); err == nil {
			trace.TreeSHA = id
		}
	}
	if mark, ok := ctx.Value(pushKey{}).(func() error); ok {
		if err := mark(); err != nil {
			return "", 0, err
		}
	}
	pushing = true
	if out, err := run("push", "--quiet", "origin", stagingBranch); err != nil {
		return "", 0, fmt.Errorf("push staging: %v: %s", err, out)
	}
	return sha, 0, nil
}

func gitCommand(ctx context.Context, dir string, auth gitAuth, args ...string) *exec.Cmd {
	// Keep shunt's askpass helper usable when inherited config disables prompts.
	gitArgs := make([]string, 0, len(args)+2)
	gitArgs = append(gitArgs, "-c", "credential.interactive=true")
	gitArgs = append(gitArgs, args...)

	cmd := exec.CommandContext(ctx, "git", gitArgs...)
	cmd.Dir = dir
	cmd.Env = append(filteredEnv(),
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
		if strings.HasPrefix(kv, "SHUNT_TOKEN=") ||
			strings.HasPrefix(kv, "SHUNT_GIT_TOKEN=") ||
			strings.HasPrefix(kv, "SHUNT_GIT_TOKEN_FILE=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}
