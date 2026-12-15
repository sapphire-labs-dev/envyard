// Package gitcache keeps local clones of service repositories and checks out the requested ref.
package gitcache

import (
	"context"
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

// Cache remembers which clones it has fetched: it fetches each one once, until Refresh.
type Cache struct {
	mu      sync.Mutex
	fetched map[string]bool
}

// Refresh makes the next Get of each repository fetch it again, to see what changed there.
func (c *Cache) Refresh() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.fetched)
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

// Get clones url into dir (or fetches it) and checks out ref: a branch of the remote, a tag or a commit. An empty ref
// means the remote's default branch. With noLinks, its symbolic links become files with the name of where they go. What is wrong but does not stop it goes to warnings.
func (c *Cache) Get(ctx context.Context, warnings io.Writer, dir, url, ref string, noLinks bool) (*Checkout, error) {
	if strings.HasPrefix(ref, "-") || strings.HasPrefix(url, "-") { // git would read it as an option
		return nil, model.Errorf("invalid git repository or ref: %s %s", url, ref)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.fetched == nil {
		c.fetched = map[string]bool{}
	}
	if _, err := exec.LookPath("git"); err != nil {
		return nil, model.Errorf("git is needed for services with 'repo' in the workspace")
	}
	if _, err := os.Stat(filepath.Join(dir, ".git")); err != nil {
		if err := os.MkdirAll(filepath.Dir(dir), 0o755); err != nil {
			return nil, err
		}
		_ = os.RemoveAll(dir)
		if out, err := git(ctx, "", "clone", "--quiet", "--no-checkout", "--", url, dir); err != nil {
			_ = os.RemoveAll(dir) // half a clone would look like one
			return nil, model.Errorf("cannot clone %s: %s", url, out)
		}
		c.fetched[dir] = true
	} else if !c.fetched[dir] {
		if out, err := git(ctx, dir, "remote", "set-url", "origin", url); err != nil {
			return nil, model.Errorf("%s: %s", dir, out)
		}
		if out, err := git(ctx, dir, "fetch", "--quiet", "--prune", "--tags", "--force", "origin"); err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			// offline or remote down: keep going with what is cached
			fmt.Fprintf(warnings, "warning: cannot fetch %s (%s); using the cached clone\n", url, strings.TrimSpace(out))
		}
		_, _ = git(ctx, dir, "remote", "set-head", "origin", "--auto")
		c.fetched[dir] = true
	}

	commit, err := resolve(ctx, dir, ref)
	if err != nil {
		return nil, model.Errorf("%s: %v", url, err)
	}
	if noLinks {
		if out, err := git(ctx, dir, "config", "core.symlinks", "false"); err != nil {
			return nil, model.Errorf("%s: %s", dir, out)
		}
	}
	if out, err := git(ctx, dir, "checkout", "--quiet", "--force", "--detach", commit); err != nil {
		return nil, model.Errorf("cannot check out %s of %s: %s", commit, url, out)
	}
	short, _ := git(ctx, dir, "rev-parse", "--short", commit)
	return &Checkout{Dir: dir, Ref: ref, Commit: strings.TrimSpace(short)}, nil
}

// resolve finds the commit of a ref, preferring the remote's branches over stale local names.
func resolve(ctx context.Context, dir, ref string) (string, error) {
	candidates := []string{"origin/HEAD"}
	if ref != "" {
		candidates = []string{"origin/" + ref, "refs/tags/" + ref, ref}
	}
	for _, name := range candidates {
		if out, err := git(ctx, dir, "rev-parse", "--verify", "--quiet", name+"^{commit}"); err == nil {
			return strings.TrimSpace(out), nil
		}
	}
	if ref == "" {
		return "", fmt.Errorf("cannot find the default branch; set 'ref' in the workspace")
	}
	branches, _ := git(ctx, dir, "branch", "-r", "--format=%(refname:lstrip=3)")
	return "", fmt.Errorf("unknown ref '%s' (branches: %s)", ref, strings.Join(strings.Fields(branches), ", "))
}

func git(ctx context.Context, dir string, args ...string) (string, error) {
	cmd := exec.CommandContext(ctx, "git", args...)
	cmd.Dir = dir
	cmd.Env = append(os.Environ(), "GIT_TERMINAL_PROMPT=0")
	out, err := cmd.CombinedOutput()
	return strings.TrimSpace(string(out)), err
}
