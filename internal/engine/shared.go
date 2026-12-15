package engine

import (
	"context"
	"sync"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Shared is a cluster that many engines of this program use at the same time, each one in a namespace of its own. The
// program has the lock of the cluster, and runs one operation at a time in each namespace.
type Shared struct {
	// Room waits until there is memory for what is going to be deployed, in bytes.
	Room func(ctx context.Context, lw *model.LoadedWorkspace, bytes int64, say func(string)) error

	one sync.Mutex // for what is of the whole cluster: creating it, and giving it images
}

// alone does something that the other engines must not do at the same time.
func (e *Engine) alone(do func() error) error {
	if e.Shared != nil {
		e.Shared.one.Lock()
		defer e.Shared.one.Unlock()
	}
	return do()
}

// room makes sure that a deploy fits.
func (j *job) room(ctx context.Context, bytes int64) error {
	if j.Shared == nil || j.Shared.Room == nil {
		return nil
	}
	return j.Shared.Room(ctx, j.lw, bytes, func(line string) { j.say("%s", line) })
}
