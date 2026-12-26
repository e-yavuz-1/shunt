//go:build !unix

package gitops

import "os/exec"

func isolateGit(*exec.Cmd) {}
