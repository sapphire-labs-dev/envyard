package execx

import (
	"bufio"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"
)

func TestOneAtATimePerCluster(t *testing.T) {
	dir := t.TempDir()
	release, err := lockIn(dir, "a", "envyard test --flow orders")
	if err != nil {
		t.Fatal(err)
	}
	_, err = lockIn(dir, "a", "envyard up")
	if err == nil || !strings.HasPrefix(err.Error(), "cluster 'a' is in use by 'envyard test --flow orders' since ") {
		t.Errorf("got %v", err)
	}
	other, err := lockIn(dir, "b", "envyard up")
	if err != nil {
		t.Fatalf("another cluster: %v", err)
	}
	other()
	release()
	again, err := lockIn(dir, "a", "envyard up")
	if err != nil {
		t.Fatalf("after it was released: %v", err)
	}
	again()
}

// TestLockEndsWithTheProcess kills a process that has the lock: this test binary, run again as a helper.
func TestLockEndsWithTheProcess(t *testing.T) {
	if dir := os.Getenv("ENVYARD_TEST_LOCK_DIR"); dir != "" {
		if _, err := lockIn(dir, "a", "helper"); err != nil {
			t.Fatal(err)
		}
		_, _ = os.Stdout.WriteString("locked\n")
		time.Sleep(time.Minute)
		return
	}
	dir := t.TempDir()
	cmd := exec.Command(os.Args[0], "-test.run=^TestLockEndsWithTheProcess$")
	cmd.Env = append(os.Environ(), "ENVYARD_TEST_LOCK_DIR="+dir)
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	for sc := bufio.NewScanner(out); sc.Scan() && sc.Text() != "locked"; {
	}
	if _, err := lockIn(dir, "a", "me"); err == nil || !strings.Contains(err.Error(), "'helper'") {
		t.Errorf("got %v", err)
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
	release, err := lockIn(dir, "a", "me")
	if err != nil {
		t.Fatalf("after the process was killed: %v", err)
	}
	release()
}
