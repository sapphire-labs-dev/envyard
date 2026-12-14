package ui

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
)

func TestCancelARun(t *testing.T) {
	s, err := New(Config{WorkspaceFile: filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	s.history = openHistory(t.TempDir())
	json := map[string]string{"Content-Type": "application/json"}

	run := newRun(runRequest{Kind: "test"})
	ctx, cancel := context.WithCancel(s.life)
	run.cancel = cancel
	s.active = run
	s.history.add(run)
	if w := do(s.Handler(), "POST", "/api/runs/other/cancel", "{}", json); w.Code != http.StatusConflict || ctx.Err() != nil {
		t.Errorf("another run: %d", w.Code)
	}
	if w := do(s.Handler(), "POST", "/api/runs/"+run.ID+"/cancel", "{}", json); w.Code != http.StatusOK || ctx.Err() == nil {
		t.Errorf("cancel: %d %s", w.Code, w.Body)
	}

	s.runs.Go(func() { s.execute(ctx, run) }) // whatever it was doing, it ends as cancelled and not as failed
	s.Close()
	if got := s.history.get(run.ID).summary(); got.Status != "cancelled" || got.Error != "" {
		t.Errorf("%+v", got)
	}
	if w := do(s.Handler(), "POST", "/api/runs", `{"kind":"test"}`, json); w.Code != http.StatusServiceUnavailable {
		t.Errorf("a run after Close: %d", w.Code)
	}
}

func TestHowARunEnds(t *testing.T) {
	for want, err := range map[string]error{"passed": nil, "cancelled": engine.ErrCancelled, "failed": context.DeadlineExceeded} {
		r := newRun(runRequest{})
		if r.finish(err); r.Status != want {
			t.Errorf("%v: %s", err, r.Status)
		}
	}
}
