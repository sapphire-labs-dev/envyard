package execx

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// errInUse says that another process holds a file.
var errInUse = errors.New("in use")

type holder struct {
	What  string
	Since time.Time
}

// lockPoll is how often somebody who waits for a cluster looks again.
const lockPoll = 500 * time.Millisecond

// Lock takes the cluster for this process: what tells the others what it is doing. While somebody else has it, it says
// so in waiting and waits for its turn; without waiting that is an error at once. The system releases it when the
// process ends, in whatever way.
func (c Cluster) Lock(ctx context.Context, what string, waiting func(why string)) (release func(), err error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		return nil, err
	}
	return waitLock(ctx, filepath.Join(dir, "envyard", "locks"), c.Name, what, waiting)
}

func waitLock(ctx context.Context, dir, cluster, what string, waiting func(string)) (func(), error) {
	said := ""
	for {
		release, err := lockIn(dir, cluster, what)
		var used inUse
		if !errors.As(err, &used) {
			return release, err
		}
		if waiting == nil {
			return nil, model.Errorf("%s; wait for it to finish", used)
		}
		if said != used.Error() {
			said = used.Error()
			waiting(said)
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(lockPoll):
		}
	}
}

// inUse says who has a cluster.
type inUse string

func (u inUse) Error() string { return string(u) }

func lockIn(dir, cluster, what string) (func(), error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	info := filepath.Join(dir, cluster+".json") // apart: on Windows nobody else can read the locked file
	f, err := openLocked(filepath.Join(dir, cluster+".lock"))
	if errors.Is(err, errInUse) {
		var h holder
		b, _ := os.ReadFile(info)
		if json.Unmarshal(b, &h) != nil || h.What == "" {
			return nil, inUse(fmt.Sprintf("cluster '%s' is in use by another envyard", cluster))
		}
		return nil, inUse(fmt.Sprintf("cluster '%s' is in use by '%s' since %s", cluster, h.What, h.Since.Local().Format("15:04")))
	}
	if err != nil {
		return nil, model.Errorf("cannot lock the cluster '%s': %v", cluster, err)
	}
	b, _ := json.Marshal(holder{What: what, Since: time.Now()})
	_ = os.WriteFile(info, b, 0o644) // without it the error only says less
	return func() {
		_ = os.Remove(info)
		_ = f.Close()
	}, nil
}
