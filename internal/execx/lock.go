package execx

import (
	"encoding/json"
	"errors"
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

// Lock takes the cluster for this process: what tells the others what it is doing. Somebody else having it is an error
// at once. The system releases it when the process ends, in whatever way.
func (c Cluster) Lock(what string) (release func(), err error) {
	dir, err := os.UserCacheDir()
	if err != nil {
		return nil, err
	}
	return lockIn(filepath.Join(dir, "envyard", "locks"), c.Name, what)
}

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
			return nil, model.Errorf("cluster '%s' is in use by another envyard; wait for it to finish", cluster)
		}
		return nil, model.Errorf("cluster '%s' is in use by '%s' since %s; wait for it to finish",
			cluster, h.What, h.Since.Local().Format("15:04"))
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
