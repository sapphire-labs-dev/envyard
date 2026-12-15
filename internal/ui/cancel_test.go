package ui

import (
	"context"
	"net/http"
	"path/filepath"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/history"
)

func TestCancelARun(t *testing.T) {
	s, err := New(Config{WorkspaceFile: filepath.Join("..", "..", "examples", "acme", "envyard-workspace.yaml")})
	if err != nil {
		t.Fatal(err)
	}
	s.history = history.Open(t.TempDir())
	json := map[string]string{"Content-Type": "application/json"}

	run := history.New("ui", history.Request{Kind: "test"})
	ctx, cancel := context.WithCancel(s.life)
	s.active, s.cancel = run, cancel
	s.history.Add(run)
	if w := do(s.Handler(), "POST", "/api/runs/other/cancel", "{}", json); w.Code != http.StatusConflict || ctx.Err() != nil {
		t.Errorf("another run: %d", w.Code)
	}
	if w := do(s.Handler(), "POST", "/api/runs/"+run.ID+"/cancel", "{}", json); w.Code != http.StatusOK || ctx.Err() == nil {
		t.Errorf("cancel: %d %s", w.Code, w.Body)
	}

	s.runs.Go(func() { s.execute(ctx, run) }) // whatever it was doing, it ends as cancelled and not as failed
	s.Close()
	if got := s.history.Get(run.ID).Now(); got.Status != "cancelled" || got.Error != "" {
		t.Errorf("%+v", got)
	}
	if w := do(s.Handler(), "POST", "/api/runs", `{"kind":"test"}`, json); w.Code != http.StatusServiceUnavailable {
		t.Errorf("a run after Close: %d", w.Code)
	}
}
