package runtime

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// reachTimeout is how long an address may take: the cluster needs a moment to route to a pod that has just become ready.
const reachTimeout = 20 * time.Second

// handleReach waits until every address takes connections.
func (a *Agent) handleReach(w http.ResponseWriter, r *http.Request) {
	var req agentapi.ReachRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), reachTimeout)
	defer cancel()
	errs := make([]error, len(req.Addresses))
	var wg sync.WaitGroup
	for i, addr := range req.Addresses {
		wg.Go(func() { errs[i] = reach(ctx, addr) })
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			fail(w, http.StatusGatewayTimeout, fmt.Errorf("%s does not take connections: %w", req.Addresses[i], err))
			return
		}
	}
	w.WriteHeader(http.StatusNoContent)
}

func reach(ctx context.Context, addr string) error {
	for {
		d := net.Dialer{Timeout: 2 * time.Second}
		c, err := d.DialContext(ctx, "tcp", addr)
		if err == nil {
			return c.Close()
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(100 * time.Millisecond):
		}
	}
}
