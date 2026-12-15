package server

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// rooms shares the memory of the cluster between the environments of the teams.
type rooms struct {
	total func(ctx context.Context) (int64, error) // of the cluster
	evict func(ctx context.Context, team string) error
	keep  time.Duration

	mu    sync.Mutex
	teams map[string]*room
	news  chan struct{} // closed when something changes
}

type room struct {
	limit int64     // 0: none
	used  int64     // by what is deployed, or about to be
	busy  bool      // a run goes on
	held  bool      // somebody deployed it to use it
	since time.Time // when its last run ended
}

// lookAgain is how often a run that waits for room looks, also without news: what was held may not be any more.
const lookAgain = 30 * time.Second

// changed wakes up who waits. The caller has the lock.
func (r *rooms) changed() {
	close(r.news)
	r.news = make(chan struct{})
}

// begin is for the start of a run of a team, which waits while its environment is being taken away. End is for its end.
func (r *rooms) begin(ctx context.Context, team string) error {
	for {
		r.mu.Lock()
		t, news := r.teams[team], r.news
		if !t.busy {
			t.busy = true
			r.mu.Unlock()
			return nil
		}
		r.mu.Unlock()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-news:
		}
	}
}

func (r *rooms) end(team, kind string, ok bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	t := r.teams[team]
	t.busy, t.since, t.held = false, time.Now(), kind == "up" && ok
	if kind == "down" && ok {
		t.used = 0
	}
	r.changed()
}

// take waits until what a team deploys fits. It takes away the environments that nobody uses, the oldest first.
func (r *rooms) take(ctx context.Context, team string, need int64, say func(string)) error {
	total, err := r.total(ctx)
	if err != nil {
		return err
	}
	said := ""
	for {
		r.mu.Lock()
		me := r.teams[team]
		if me.limit > 0 && need > me.limit {
			r.mu.Unlock()
			return model.Errorf("this needs %s of memory, and the limit of the team %s is %s", size(need), team, size(me.limit))
		}
		if need > total {
			r.mu.Unlock()
			return model.Errorf("this needs %s of memory, and the server has %s", size(need), size(total))
		}
		free, victim := total, ""
		var using []string
		for _, name := range model.SortedKeys(r.teams) {
			t := r.teams[name]
			if name == team || t.used == 0 {
				continue
			}
			free -= t.used
			using = append(using, name+" "+size(t.used))
			if idle := !t.busy && (!t.held || time.Since(t.since) > r.keep); idle && (victim == "" || t.since.Before(r.teams[victim].since)) {
				victim = name
			}
		}
		if need <= free {
			me.used = need
			r.mu.Unlock()
			return nil
		}
		if victim == "" && me.used > 0 { // who waits must not keep room that another one may be waiting for
			victim = team
		}
		if victim != "" {
			v := r.teams[victim]
			busy := v.busy
			v.busy = true // its next run waits for this
			r.mu.Unlock()
			if victim != team {
				say(fmt.Sprintf("making room: the environment of the team %s is idle", victim))
			}
			err := r.evict(ctx, victim)
			r.mu.Lock()
			v.busy = busy
			if err == nil {
				v.used, v.held = 0, false
			}
			r.changed()
			r.mu.Unlock()
			if err != nil {
				return err
			}
			continue
		}
		news := r.news
		r.mu.Unlock()
		if why := fmt.Sprintf("waiting for room: this needs %s of %s, and there is in use: %s", size(need), size(total), strings.Join(using, ", ")); why != said {
			said = why
			say(why)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-news:
		case <-time.After(lookAgain):
		}
	}
}

func size(bytes int64) string { return fmt.Sprintf("%.1f GiB", float64(bytes)/(1<<30)) }
