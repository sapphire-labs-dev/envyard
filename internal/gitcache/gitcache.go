// Package gitcache keeps local clones of service repositories and checks out the requested ref.
package gitcache

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strings"
	"sync"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Checkout is a service repository checked out at some commit.
type Checkout struct {
	Dir    string // working tree
	Ref    string // what was asked ("" = the remote's default branch)
	Commit string // short sha
}

var (
	mu      sync.Mutex
	fetched = map[string]bool{} // clones already fetched in this run

	// Warnings receives non-fatal problems (e.g. offline: using the cached clone).
	Warnings io.Writer = os.Stderr
)

// NewRun makes the next Get of each repository fetch again. The CLI is one run per process; a long-lived
// process (envyard ui) calls it before every operation so remote changes are seen.
func NewRun() {
	mu.Lock()
	defer mu.Unlock()
	fetched = map[string]bool{}
}

// Dir is the folder of a ref of a service: each one has its own, so that reading one does not change the files of
// another that is being built or tested.
func Dir(repos, service, ref string) string {
	if ref == "" {
		return filepath.Join(repos, service)
	}
	sum := sha256.Sum256([]byte(ref)) // refs that differ only in what is replaced, or in case
	return filepath.Join(repos, fmt.Sprintf("%s@%.40s-%x", service, unsafe.ReplaceAllString(ref, "_"), sum[:4]))
}

var unsafe = regexp.MustCompile(`[^A-Za-z0-9._-]`)

// Get clones url into dir (or fetches it, once per process) and checks out ref: a branch of the remote,
// a tag or a commit. An empty ref means the remote's default branch.
func Get(dir, url, ref string) (*Checkout, error) {
	if strings.HasPrefix(ref, "-") || strings.HasPrefix(url, "-") { // git would read it as an option
		return nil, model.Errorf("invalid git repository or ref: %s %s", url, ref)
	}
	mu.Lock()
	defer mu.Unlock()
	if _, err := exec.LookPath("git"); err != nil {
		return nil, model.Errorf("git is needed for services with 'repo' in the workspace")
	}
	if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
		if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
			return nil, err
		}
		_ = os.RemoveAll(dir)
		if out, err := git("", "clone", "--quiet", "--no-checkout", "--", url, dir); err != nil {
			return nil, model.Errorf("cannot clone %s: %s", url, out)
		}
		fetched[dir] = true
	} else if !fetched[dir] {
		if out, err := git(dir, "remote", "set-url", "origin", url); err != nil {
			return nil, model.Errorf("%s: %s", dir, out)
		}
		if out, err := git(dir, "fetch", "--quiet", "--prune", "--tags", "--force", "origin"); err != nil {
			// offline or remote down: keep going with what is cached
			fmt.Fprintf(Warnings, "warning: cannot fetch %s (%s); using the cached clone\n", url, strings.TrimSpace(out))
		}
		_, _ = git(dir, "remote", "set-head", "origin", "--auto")
		fetched[dir] = true
	}

	commit, err := resolve(dir, ref)
	if err != nil {
		return nil, model.Errorf("%s: %v", url, err)
	}
	if out, err := git(dir, "checkout", "--quiet", "--force", "--detach", commit); err != nil {
		return nil, model.Errorf("cannot check out %s of %s: %s", commit, url, out)
	}
	short, _ := git(dir, "rev-parse", "--short", commit)
	return &Checkout{Dir: dir, Ref: ref, Commit: strings.TrimSpace(short)}, nil
}

// resolve finds the commit of a ref, preferring the remote's branches over stale local names.
func resolve(dir, ref string) (string, error) {
	candidates := []string{"origin/HEAD"}
	if ref != "" {
		candidates = []string{"origin/" + ref, "refs/tags/" + ref, ref}
	}
	for _, c := range candidates {
		if out, err := git(dir, "rev-parse", "--verify", "--quiet", c+"^{commit}"); err == nil {
			return strings.TrimSpace(out), nil
		}
	}
	if ref == "" {
		return "", fmt.Errorf("cannot find the default branch; set 'ref' in the workspace")
	}
	branches, _ := git(dir, "branch", "-r", "--format=%(refname:lstrip=3)")
	return "", fmt.Errorf("unknown ref '%s' (branches: %s)", ref, strings.Join(strings.Fields(branches), ", "))
}

func git(dir string, args ...string) (string, error) {
	cmd := exec.Command("git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}
