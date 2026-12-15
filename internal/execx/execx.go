// Package execx runs the external tools Envyard drives: kind, kubectl, docker, mvn.
//
// Every program ends, with those that it started, when the context of the call does. What the user may want to see (the
// commands and what they print) goes to the Out of Docker or Cluster.
package execx

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Windows reports whether we run on Windows.
var Windows = runtime.GOOS == "windows"

// Which finds a tool on PATH.
func Which(tool string) (string, bool) {
	p, err := exec.LookPath(tool)
	return p, err == nil
}

// command is a program that ends with ctx.
func command(ctx context.Context, name string, args ...string) *exec.Cmd {
	cmd := exec.CommandContext(ctx, name, args...)
	KillTree(cmd)
	cmd.WaitDelay = 5 * time.Second // for what keeps its output open after it ended
	cmd.Env = environment()
	return cmd
}

// environment is the one of this process. Without the attestations, which have the time, Docker gives the same id to an
// image that did not change, and it is not loaded again.
func environment() []string { return append(os.Environ(), "BUILDX_NO_DEFAULT_ATTESTATIONS=1") }

// say writes a line for the user; a nil writer is for who wants none.
func say(out io.Writer, format string, a ...any) {
	if out != nil {
		fmt.Fprintf(out, format+"\n", a...)
	}
}

// run shows a command and what it prints, and fails on a non-zero exit.
func run(ctx context.Context, out io.Writer, dir, name string, args ...string) error {
	cmd := command(ctx, name, args...)
	cmd.Dir = dir
	return show(out, cmd, name, args...)
}

func show(out io.Writer, cmd *exec.Cmd, name string, args ...string) error {
	line := name + " " + strings.Join(args, " ")
	say(out, "  $ %s", line)
	if _, ok := Which(name); !ok {
		return model.Errorf("'%s' not found on PATH. Run 'envyard doctor'.", name)
	}
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Run(); err != nil {
		return model.Errorf("command failed (%v): %s", err, line)
	}
	return nil
}

// runLine is run for a free-form shell command line (image.build.type=command).
func runLine(ctx context.Context, out io.Writer, dir, line string) error {
	say(out, "  $ %s", line)
	cmd := Shell(ctx, dir, line)
	KillTree(cmd)
	cmd.WaitDelay = 5 * time.Second
	cmd.Env = environment()
	cmd.Stdout, cmd.Stderr = out, out
	if err := cmd.Run(); err != nil {
		return model.Errorf("command failed (%v): %s", err, line)
	}
	return nil
}

// Capture runs a command without showing it and returns what it printed; if it failed, with its errors.
func Capture(ctx context.Context, name string, args ...string) (string, bool) {
	return capture(command(ctx, name, args...))
}

func capture(cmd *exec.Cmd) (string, bool) {
	var stdout, stderr bytes.Buffer
	cmd.Stdout, cmd.Stderr = &stdout, &stderr
	if err := cmd.Run(); err != nil {
		return strings.TrimSpace(stdout.String() + stderr.String()), false
	}
	return strings.TrimSpace(stdout.String()), true
}
