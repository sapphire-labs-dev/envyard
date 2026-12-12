package execx

import (
	"context"
	"os/exec"
	"syscall"
)

// Shell is a command line for the shell of the system. cmd does not read arguments as other programs do, so the line
// goes as it is: otherwise its quotes would arrive escaped.
func Shell(ctx context.Context, dir, line string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "cmd")
	cmd.SysProcAttr = &syscall.SysProcAttr{CmdLine: `cmd /s /c "` + line + `"`}
	cmd.Dir = dir
	return cmd
}
