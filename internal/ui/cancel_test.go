package ui

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/history"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// Runs wait for their turn, and can be cancelled while they wait and while they go on.
func TestTheQueue(t *testing.T) {
	s, err := New(Config{WorkspaceFile: filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	s.history = history.Open(t.TempDir())
	started := make(chan string)
	s.cfg.Team = &Team{Prepare: func(*model.LoadedWorkspace) {}, Before: func(ctx context.Context, run *history.Run) error {
		started <- run.ID
		<-ctx.Done()
		return ctx.Err()
	}}
	header := map[string]string{"Content-Type": "application/json"}
	start := func() history.Summary {
		w := do(s.Handler(), "POST", "/api/runs", `{"kind":"test"}`, header)
		var out history.Summary
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil || w.Code != http.StatusOK || out.Status != history.Queued {
			t.Fatalf("%d %s", w.Code, w.Body)
		}
		return out
	}
	cancel := func(id string) int { return do(s.Handler(), "POST", "/api/runs/"+id+"/cancel", "{}", header).Code }
	one := start()
	if id := <-started; id != one.ID {
		t.Fatal(id)
	}
	two, three := start(), start()
	if cancel("other") != http.StatusConflict {
		t.Error("another run")
	}
	if cancel(two.ID) != http.StatusOK || s.history.Get(two.ID).Now().Status != history.Cancelled {
		t.Error("one that waits")
	}
	if s.history.Get(one.ID).Now().Status != history.Running || s.history.Get(three.ID).Now().Status != history.Queued {
		t.Error("the others go on")
	}
	if cancel(one.ID) != http.StatusOK {
		t.Error("the one that goes on")
	}
	if id := <-started; id != three.ID {
		t.Error("the next one starts")
	}
	s.Close()
	for _, r := range []history.Summary{one, three} {
		if got := s.history.Get(r.ID).Now(); got.Status != history.Cancelled || got.Error != "" {
			t.Errorf("%+v", got)
		}
	}
	if w := do(s.Handler(), "POST", "/api/runs", `{"kind":"test"}`, header); w.Code != http.StatusServiceUnavailable {
		t.Errorf("a run after Close: %d", w.Code)
	}
}

func TestATeamThatDoesNotBuild(t *testing.T) {
	s, err := New(Config{WorkspaceFile: filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml"), Team: &Team{}})
	if err != nil {
		t.Fatal(err)
	}
	s.history = history.Open(t.TempDir())
	w := do(s.Handler(), "POST", "/api/runs", `{"kind":"test","local":["orders"]}`, map[string]string{"Content-Type": "application/json"})
	if w.Code != http.StatusForbidden || len(s.history.List()) != 0 {
		t.Errorf("%d %s", w.Code, w.Body)
	}
}
