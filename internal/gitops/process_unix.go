//go:build unix

package gitops

import (
	"os"
	"os/exec"
	"syscall"
)

// Stop transport helpers too. A child can keep the output pipe open or
// finish pushing after the caller has abandoned the staging attempt.
func isolateGit(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error {
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
		if err == syscall.ESRCH {
			return os.ErrProcessDone
		}
		return err
	}
}
