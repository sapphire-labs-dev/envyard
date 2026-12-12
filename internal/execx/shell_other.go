//go:build !windows

package execx

import (
	"context"
	"os/exec"
)

// Shell is a command line for the shell of the system.
func Shell(ctx context.Context, dir, line string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, "sh", "-c", line)
	cmd.Dir = dir
	return cmd
}
