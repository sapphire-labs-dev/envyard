// Package fetch gets the contracts that are not in the service repositories, with a command of the workspace. It knows
// nothing about where they are: a schema registry, a git server, a bucket...
package fetch

import (
	"cmp"
	"context"
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Placeholders of the command.
const (
	ID   = "{{id}}"
	File = "{{file}}"
)

const (
	timeout = time.Minute

	// DefaultLimit is how many contracts a run may fetch, unless the workspace says otherwise.
	DefaultLimit = 200
)

// maxSize is for one contract: more than this is not a contract but a whole repository of them.
var maxSize int64 = 5 << 20

// validID keeps ids, which come from the repositories of other teams, from adding anything to the command.
var validID = regexp.MustCompile(`^[A-Za-z0-9_][A-Za-z0-9._/:@=+-]*$`)

// Cache remembers the contracts of a run: it fetches each one once, until Refresh.
type Cache struct {
	mu   sync.Mutex
	done map[string]result // by file
}

type result struct {
	path string
	err  error
}

// Refresh makes the next Get of each contract fetch it again.
func (c *Cache) Refresh() {
	c.mu.Lock()
	defer c.mu.Unlock()
	clear(c.done)
}

// CheckID tells whether an id can go in the command.
func CheckID(id string) error {
	if !validID.MatchString(id) || strings.Contains(id, "..") {
		return model.Errorf("invalid contract id '%s' (letters, digits and . _ / : @ = + -)", id)
	}
	return nil
}

// Get runs the command for a contract, in the folder of the workspace, and returns the file with it. If the command
// fails, it returns the copy of an earlier run, if there is one. It stops at from.Limit contracts per run. What is wrong but
// does not stop it goes to warnings.
func (c *Cache) Get(ctx context.Context, warnings io.Writer, root string, from model.Contracts, id string) (string, error) {
	command := from.Fetch
	if err := CheckID(id); err != nil {
		return "", err
	}
	// the name depends on the command, so that another source does not reuse these copies
	sum := sha256.Sum256([]byte(command + "\n" + id))
	name := fmt.Sprintf("%.60s-%x", strings.NewReplacer("/", "_", ":", "_").Replace(id), sum[:6])
	path := filepath.Join(root, ".envyard", "contracts", name)

	c.mu.Lock()
	defer c.mu.Unlock()
	if r, ok := c.done[path]; ok {
		return r.path, r.err
	}
	if limit := cmp.Or(from.Limit, DefaultLimit); len(c.done) >= limit {
		return "", model.Errorf("contract:%s was not fetched: this run already fetched %d contracts (contracts.limit in the workspace)", id, limit)
	}
	r := result{path: path}
	if err := run(ctx, root, command, id, name); err != nil {
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
		if _, missing := os.Stat(path); missing != nil {
			r = result{err: err}
		} else {
			fmt.Fprintf(warnings, "warning: %v; using the last copy\n", err)
		}
	}
	if c.done == nil {
		c.done = map[string]result{}
	}
	c.done[path] = r
	return r.path, r.err
}

func run(ctx context.Context, root, command, id, name string) error {
	dir, err := model.WorkDir(root, "contracts")
	if err != nil {
		return err
	}
	tmp := filepath.Join(dir, name+".new")
	defer os.Remove(tmp)
	_ = os.Remove(tmp) // of a run that was interrupted

	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	// relative, so that a workspace in a folder with spaces needs no quotes
	line := strings.NewReplacer(ID, id, File, ".envyard/contracts/"+name+".new").Replace(command)
	cmd := execx.Shell(ctx, root, line)
	cmd.WaitDelay = 2 * time.Second
	execx.KillTree(cmd)
	tooBig := watchSize(ctx, cancel, tmp)
	out, err := cmd.CombinedOutput()
	late := ctx.Err() == context.DeadlineExceeded
	cancel()
	switch {
	case <-tooBig:
		return model.Errorf("cannot fetch contract:%s: it is bigger than %d MB; the command must write a single contract", id, maxSize>>20)
	case late:
		err = fmt.Errorf("no answer after %s", timeout)
	}
	if err != nil {
		return model.Errorf("cannot fetch contract:%s: %v %s", id, err, short(string(out)))
	}
	if st, err := os.Stat(tmp); err != nil || st.Size() == 0 {
		return model.Errorf("cannot fetch contract:%s: the command worked but wrote nothing to %s", id, File)
	}
	return os.Rename(tmp, filepath.Join(dir, name))
}

// watchSize stops the command when the file it writes is too big. The channel tells so once the context is done.
func watchSize(ctx context.Context, stop func(), file string) <-chan bool {
	out := make(chan bool, 1)
	tooBig := func() bool { st, err := os.Stat(file); return err == nil && st.Size() > maxSize }
	go func() {
		for {
			select {
			case <-ctx.Done():
				out <- tooBig()
				return
			case <-time.After(100 * time.Millisecond):
				if tooBig() {
					stop()
				}
			}
		}
	}()
	return out
}

func short(s string) string {
	s = strings.Join(strings.Fields(s), " ")
	if len(s) > 300 {
		s = s[:300] + "..."
	}
	return s
}
