package model

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
)

// WorkDir creates a folder under .envyard, next to the workspace: clones, contracts, manifests and past runs. Runs have
// the requests and messages of the scenarios, so git ignores all of it, also in the repositories of others.
func WorkDir(root string, parts ...string) (string, error) {
	base := filepath.Join(root, ".envyard")
	dir := filepath.Join(append([]string{base}, parts...)...)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", err
	}
	ignore := filepath.Join(base, ".gitignore")
	if _, err := os.Stat(ignore); errors.Is(err, fs.ErrNotExist) {
		if err := os.WriteFile(ignore, []byte("*\n"), 0o644); err != nil {
			return "", err
		}
	}
	return dir, nil
}
