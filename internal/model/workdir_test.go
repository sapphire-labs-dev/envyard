package model

import (
	"os"
	"path/filepath"
	"testing"
)

func TestWorkDirIsIgnoredByGit(t *testing.T) {
	root := t.TempDir()
	ignore := filepath.Join(root, ".envyard", ".gitignore")
	for _, want := range []string{"*\n", "mine"} { // it does not change one that is there
		dir, err := WorkDir(root, "runs", "a")
		if err != nil || dir != filepath.Join(root, ".envyard", "runs", "a") {
			t.Fatal(dir, err)
		}
		if b, err := os.ReadFile(ignore); err != nil || string(b) != want {
			t.Errorf("%q, %v", b, err)
		}
		_ = os.WriteFile(ignore, []byte("mine"), 0o644)
	}
}
