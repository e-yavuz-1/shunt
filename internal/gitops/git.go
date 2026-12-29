// Package gitops builds integration ("staging") branches by merging PR head
// refs onto a base branch in a throwaway local clone, shelling out to git.
package gitops

import (
	"context"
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
	PR   int
	Ref  string // e.g. refs/pull/12/head
	Head string
}

// Staging identifies both ends of the tested chain.
type Staging struct {
	SHA  string
	Base string
}

type gitAuth struct {
	askpass   string
	user      string
	tokenFile string
}

// BuildStaging creates stagingBranch from base, merges each ref in order, pushes
// it, and returns the tip and base. The caller must pass a fresh branch name for
// each attempt. On a merge conflict it returns the offending PR number
// (conflictPR > 0) with an error.
func (s *Stager) BuildStaging(ctx context.Context, base, stagingBranch string, refs []MergedRef) (stage Staging, conflictPR int, err error) {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	defer func() {
		if err != nil && ctx.Err() != nil {
			conflictPR, err = 0, ctx.Err()
		}
	}()
	parent, err := os.MkdirTemp("", "shunt-stage-")
	if err != nil {
		return Staging{}, 0, err
	}
	defer os.RemoveAll(parent)

	dir := parent + "/repo"
	askpass := parent + "/askpass.sh"
	tokenFile := parent + "/token"
	if err := os.WriteFile(tokenFile, []byte(s.gitToken), 0600); err != nil {
		return Staging{}, 0, err
	}
	if err := os.WriteFile(askpass, []byte(askpassScript), 0700); err != nil {
		return Staging{}, 0, err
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
		// Successful rev-parse and ls-files output must exclude diagnostics.
		out, err := cmd.Output()
		if exit, ok := err.(*exec.ExitError); ok {
			out = append(out, exit.Stderr...)
		}
		return strings.TrimSpace(string(out)), err
	}

	if out, err := run("clone", "--quiet", "--no-tags", "--no-checkout", "--single-branch", "--branch", base, s.remoteURL, dir); err != nil {
		return Staging{}, 0, fmt.Errorf("clone: %v: %s", err, out)
	}
	if _, err := run("config", "user.name", s.authorName); err != nil {
		return Staging{}, 0, err
	}
	if _, err := run("config", "user.email", s.authorEmail); err != nil {
		return Staging{}, 0, err
	}
	if out, err := run("checkout", "-B", stagingBranch, "origin/"+base); err != nil {
		return Staging{}, 0, fmt.Errorf("checkout base %q: %v: %s", base, err, out)
	}
	baseSHA, err := run("rev-parse", "HEAD")
	if err != nil {
		return Staging{}, 0, err
	}
	for _, r := range refs {
		if out, err := run("fetch", "--quiet", "origin", r.Ref); err != nil {
			return Staging{}, 0, fmt.Errorf("fetch pr %d (%s): %v: %s", r.PR, r.Ref, err, out)
		}
		head, err := run("rev-parse", "FETCH_HEAD")
		if err != nil || head != r.Head {
			return Staging{}, 0, fmt.Errorf("cannot verify staged head for PR #%d", r.PR)
		}
		if out, err := run("merge", "--no-ff", "-m", fmt.Sprintf("mq: merge PR #%d", r.PR), "FETCH_HEAD"); err != nil {
			unmerged, checkErr := run("ls-files", "-u")
			if checkErr != nil || unmerged == "" {
				return Staging{}, 0, fmt.Errorf("merge pr %d: %w", r.PR, err)
			}
			_, _ = run("merge", "--abort")
			return Staging{}, r.PR, fmt.Errorf("merge pr %d conflict: %s", r.PR, out)
		}
	}
	sha, err := run("rev-parse", "HEAD")
	if err != nil {
		return Staging{}, 0, err
	}
	if out, err := run("push", "--quiet", "origin", stagingBranch); err != nil {
		return Staging{}, 0, fmt.Errorf("push staging: %v: %s", err, out)
	}
	return Staging{SHA: sha, Base: baseSHA}, 0, nil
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
			strings.HasPrefix(kv, "SHUNT_POSTGRES_DSN=") ||
			strings.HasPrefix(kv, "SHUNT_WEBHOOK_SECRET=") ||
			strings.HasPrefix(kv, "SHUNT_GIT_TOKEN=") ||
			strings.HasPrefix(kv, "SHUNT_GIT_TOKEN_FILE=") {
			continue
		}
		out = append(out, kv)
	}
	return out
}
