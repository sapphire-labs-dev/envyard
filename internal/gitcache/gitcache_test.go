package gitcache

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

func git_(t *testing.T, dir string, args ...string) {
	t.Helper()
	cmd := exec.Command("git", append([]string{"-c", "user.name=t", "-c", "user.email=t@t"}, args...)...)
	cmd.Dir = dir
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("git %v: %v\n%s", args, err, out)
	}
}

// A new commit on the remote is seen by the next run (fetch once per process).
func TestFetchesNewCommits(t *testing.T) {
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not installed")
	}
	remote := t.TempDir()
	git_(t, remote, "init", "-q", "-b", "main")
	os.WriteFile(filepath.Join(remote, "a.txt"), []byte("1"), 0o644)
	git_(t, remote, "add", "-A")
	git_(t, remote, "commit", "-q", "-m", "one")

	cache := filepath.Join(t.TempDir(), "repos", "svc")
	url := "file:///" + filepath.ToSlash(remote)
	var c Cache
	c1, err := c.Get(t.Context(), t.Output(), cache, url, "", false)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(c1.Dir, "a.txt")); string(b) != "1" {
		t.Fatalf("content %q", b)
	}

	os.WriteFile(filepath.Join(remote, "a.txt"), []byte("2"), 0o644)
	git_(t, remote, "commit", "-q", "-am", "two")
	c2, _ := c.Get(t.Context(), t.Output(), cache, url, "main", false) // same process: no fetch yet
	if c2.Commit != c1.Commit {
		t.Fatalf("fetched twice in one run")
	}
	c.Refresh()
	c3, err := c.Get(t.Context(), t.Output(), cache, url, "main", false)
	if err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(c3.Dir, "a.txt")); c3.Commit == c1.Commit || string(b) != "2" {
		t.Fatalf("new commit not seen: %s %q", c3.Commit, b)
	}
}

func TestOptionsAreNotRefs(t *testing.T) {
	for _, c := range [][2]string{{"--upload-pack=x", ""}, {"https://x.example/r.git", "--output=x"}} {
		if _, err := (&Cache{}).Get(t.Context(), t.Output(), filepath.Join(t.TempDir(), "r"), c[0], c[1], false); err == nil || !strings.Contains(err.Error(), "invalid git repository or ref") {
			t.Errorf("%v: %v", c, err)
		}
	}
}
