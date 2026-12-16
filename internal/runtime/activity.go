package runtime

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
)

// handleActivity says whether the services are still at something that can be seen: a request without a response or a
// message that its consumer did not read.
func (a *Agent) handleActivity(w http.ResponseWriter, r *http.Request) {
	var req agentapi.ActivityRequest
	if err := decode(r, &req); err != nil {
		fail(w, http.StatusBadRequest, err)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	var out agentapi.Activity
	for _, svc := range req.Services {
		p, err := a.proxyActivity(ctx, svc)
		if err != nil {
			fail(w, http.StatusBadGateway, err)
			return
		}
		out.Seen += p.Seen
		if p.Open > 0 {
			out.Busy, out.Why = true, svc+" did not answer a request yet"
		}
	}
	if req.Kafka && len(a.Kafka) > 0 {
		group, seen, err := a.kafkaActivity(ctx)
		if err != nil {
			fail(w, http.StatusBadGateway, err)
			return
		}
		out.Seen += seen
		if group != "" {
			out.Busy, out.Why = true, "the consumer group "+group+" did not commit every message yet"
		}
	}
	writeJSON(w, http.StatusOK, out)
}

func (a *Agent) proxyActivity(ctx context.Context, svc string) (p agentapi.ProxyActivity, err error) {
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("http://%s:%d/activity", svc, agentapi.AdminPort), nil)
	resp, err := a.http.Do(req)
	if err != nil {
		return p, fmt.Errorf("proxy of %s: %w", svc, err)
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(&p); err != nil {
		return p, fmt.Errorf("proxy of %s: %w", svc, err)
	}
	return p, nil
}

func (a *Agent) kafkaActivity(ctx context.Context) (group string, seen int64, err error) {
	cl, err := a.client()
	if err != nil {
		return "", 0, err
	}
	defer cl.Close()
	adm := kadm.NewClient(cl)
	ends, err := adm.ListEndOffsets(ctx)
	if err != nil {
		return "", 0, err
	}
	ends.Each(func(o kadm.ListedOffset) {
		if o.Topic != "__consumer_offsets" && o.Err == nil {
			seen += o.Offset
		}
	})
	groups, err := adm.ListGroups(ctx)
	if err != nil {
		return "", 0, err
	}
	lags, err := adm.Lag(ctx, groups.Groups()...)
	if err != nil {
		return "", 0, err
	}
	behind := slices.DeleteFunc(lagParts(lags), func(p lagPart) bool { return !p.members || p.commit < 0 || p.lag <= 0 })
	if behind, err = a.withMessages(ctx, behind); err != nil { // a transaction leaves lag without messages, for good
		return "", 0, err
	}
	if i := slices.IndexFunc(behind, func(p lagPart) bool { return p.lag > 0 }); i >= 0 {
		group = behind[i].group
	}
	return group, seen, nil
}
