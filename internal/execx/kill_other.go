//go:build !windows

package execx

import (
	"os/exec"
	"syscall"
)

// KillTree makes the end of the context of a command also end the programs it started. A Ctrl+C in the terminal does not
// reach it: who started it decides when it ends.
func KillTree(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
}
