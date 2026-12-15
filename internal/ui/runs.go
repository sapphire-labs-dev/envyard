package ui

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/report"
)

// runRequest is what the browser asks for. Kind: "test", "up" or "down".
type runRequest struct {
	Kind       string            `json:"kind"`
	Flow       string            `json:"flow"` // test: "" = every flow
	Local      []string          `json:"local"`
	With       []string          `json:"with"`
	Mock       []string          `json:"mock"`
	Tags       map[string]string `json:"tags"` // "" -> tag for every published service, or service -> tag
	Refs       map[string]string `json:"refs"`
	Reset      bool              `json:"reset"`
	SkipBuild  bool              `json:"skipBuild"`
	SkipDeploy bool              `json:"skipDeploy"`
	Together   bool              `json:"together"` // every flow in one environment
}

// Run is one operation started from the UI, kept in memory and in .envyard/runs/<id>.json.
type Run struct {
	ID      string                       `json:"id"`
	Request runRequest                   `json:"request"`
	Started time.Time                    `json:"started"`
	Ended   time.Time                    `json:"ended,omitzero"`
	Status  string                       `json:"status"` // running, passed, failed, cancelled
	Error   string                       `json:"error,omitempty"`
	Passed  int                          `json:"passed"`
	Failed  int                          `json:"failed"`
	Events  []engine.Event               `json:"events"`
	Log     string                       `json:"log"`
	Report  *report.View                 `json:"report,omitempty"`
	Modes   map[string]map[string]string `json:"-"`

	cancel context.CancelFunc

	mu   sync.Mutex
	log  strings.Builder
	subs map[chan streamMsg]bool
}

// summary is a run without its log and events (for the history list).
type summary struct {
	ID      string     `json:"id"`
	Request runRequest `json:"request"`
	Started time.Time  `json:"started"`
	Ended   time.Time  `json:"ended,omitzero"`
	Status  string     `json:"status"`
	Error   string     `json:"error,omitempty"`
	Passed  int        `json:"passed"`
	Failed  int        `json:"failed"`
}

type streamMsg struct {
	Kind string // "event", "log", "end"
	Data any
}

func newRun(req runRequest) *Run {
	return &Run{ID: time.Now().Format("20060102-150405.000"), Request: req, Started: time.Now(),
		Status: "running", subs: map[chan streamMsg]bool{}}
}

// Write receives the log (commands and their output).
func (r *Run) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log.Write(p)
	r.broadcast(streamMsg{Kind: "log", Data: string(p)})
	return len(p), nil
}

func (r *Run) event(ev engine.Event) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Events = append(r.Events, ev)
	r.broadcast(streamMsg{Kind: "event", Data: ev})
}

func (r *Run) finish(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Ended = time.Now()
	switch {
	case errors.Is(err, engine.ErrCancelled):
		r.Status = "cancelled"
	case err != nil:
		r.Status, r.Error = "failed", err.Error()
	case r.Failed > 0:
		r.Status = "failed"
	default:
		r.Status = "passed"
	}
	r.Log = r.log.String()
	r.broadcast(streamMsg{Kind: "end", Data: r.summaryLocked()})
	for ch := range r.subs {
		close(ch)
	}
	r.subs = map[chan streamMsg]bool{}
}

// broadcast never blocks the run: a subscriber that cannot keep up loses messages (and will reload).
func (r *Run) broadcast(m streamMsg) {
	for ch := range r.subs {
		select {
		case ch <- m:
		default:
		}
	}
}

// subscribe returns what happened so far and a channel with what comes next (nil when the run ended).
func (r *Run) subscribe() (log string, events []engine.Event, ch chan streamMsg) {
	r.mu.Lock()
	defer r.mu.Unlock()
	events = append([]engine.Event(nil), r.Events...)
	if r.Status != "running" {
		return r.Log, events, nil
	}
	ch = make(chan streamMsg, 1024)
	r.subs[ch] = true
	return r.log.String(), events, ch
}

func (r *Run) unsubscribe(ch chan streamMsg) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.subs, ch)
}

func (r *Run) summaryLocked() summary {
	return summary{ID: r.ID, Request: r.Request, Started: r.Started, Ended: r.Ended, Status: r.Status,
		Error: r.Error, Passed: r.Passed, Failed: r.Failed}
}

func (r *Run) summary() summary {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.summaryLocked()
}

// snapshot is a copy safe to encode while the run goes on.
func (r *Run) snapshot() *Run {
	r.mu.Lock()
	defer r.mu.Unlock()
	return &Run{ID: r.ID, Request: r.Request, Started: r.Started, Ended: r.Ended, Status: r.Status, Error: r.Error,
		Passed: r.Passed, Failed: r.Failed, Events: append([]engine.Event(nil), r.Events...), Log: r.log.String(),
		Report: r.Report}
}

type history struct {
	dir  string
	mu   sync.Mutex
	runs map[string]*Run
}

func openHistory(dir string) *history {
	h := &history{dir: dir, runs: map[string]*Run{}}
	files, _ := filepath.Glob(filepath.Join(dir, "*.json"))
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			continue
		}
		var r Run
		if json.Unmarshal(b, &r) != nil || r.ID == "" {
			continue
		}
		if r.Status == "running" { // the process died during the run
			r.Status, r.Error = "failed", "interrupted (envyard ui was stopped)"
		}
		r.log.WriteString(r.Log)
		r.subs = map[chan streamMsg]bool{}
		h.runs[r.ID] = &r
	}
	return h
}

func (h *history) add(r *Run) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.runs[r.ID] = r
}

func (h *history) get(id string) *Run {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.runs[id]
}

// list returns the runs, newest first.
func (h *history) list() []summary {
	h.mu.Lock()
	runs := make([]*Run, 0, len(h.runs))
	for _, r := range h.runs {
		runs = append(runs, r)
	}
	h.mu.Unlock()
	out := make([]summary, len(runs))
	for i, r := range runs {
		out[i] = r.summary()
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID > out[j].ID })
	return out
}

func (h *history) save(r *Run) error {
	if err := os.MkdirAll(h.dir, 0o755); err != nil {
		return err
	}
	b, err := json.Marshal(r.snapshot())
	if err != nil {
		return err
	}
	return os.WriteFile(filepath.Join(h.dir, r.ID+".json"), b, 0o644)
}

func (h *history) reportFile(id string) string { return filepath.Join(h.dir, id+".html") }

func (h *history) delete(id string) error {
	h.mu.Lock()
	r := h.runs[id]
	if r == nil {
		h.mu.Unlock()
		return fmt.Errorf("run %s not found", id)
	}
	if r.summary().Status == "running" {
		h.mu.Unlock()
		return fmt.Errorf("run %s is still running", id)
	}
	delete(h.runs, id)
	h.mu.Unlock()
	os.Remove(h.reportFile(id))
	return os.Remove(filepath.Join(h.dir, id+".json"))
}
