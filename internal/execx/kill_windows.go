package execx

import (
	"os/exec"
	"strconv"
)

// KillTree makes the end of the context of a command also end the programs it started.
func KillTree(cmd *exec.Cmd) {
	cmd.Cancel = func() error {
		return exec.Command("taskkill", "/T", "/F", "/PID", strconv.Itoa(cmd.Process.Pid)).Run()
	}
}
