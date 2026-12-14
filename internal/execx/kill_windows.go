package execx

import (
	"os/exec"
	"strconv"
	"syscall"
)

// KillTree makes the end of the context of a command also end the programs it started. A Ctrl+C in the terminal does not
// reach it: who started it decides when it ends.
func KillTree(cmd *exec.Cmd) {
	if cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.CreationFlags |= syscall.CREATE_NEW_PROCESS_GROUP
	cmd.Cancel = func() error {
		return exec.Command("taskkill", "/T", "/F", "/PID", strconv.Itoa(cmd.Process.Pid)).Run()
	}
}
