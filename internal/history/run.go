// Package history keeps the runs of a workspace, whoever started them, and says what they have in common.
package history

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/coverage"
	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/report"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

// Request is what was asked for. Kind: "test", "up" or "down".
type Request struct {
	Kind       string            `json:"kind"`
	Flow       string            `json:"flow"` // test: "" = every flow
	Scenarios  []string          `json:"scenarios,omitempty"`
	Failed     bool              `json:"failed,omitempty"` // only the scenarios that failed the last time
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

// Statuses of a run.
const (
	Queued    = "queued"
	Running   = "running"
	Passed    = "passed"
	Failed    = "failed"
	Cancelled = "cancelled"
)

// Summary is a run without its log, events and report.
type Summary struct {
	ID      string    `json:"id"`
	Source  string    `json:"source,omitempty"` // "cli" or "ui"
	By      string    `json:"by,omitempty"`     // who asked for it, in a server
	Request Request   `json:"request"`
	Started time.Time `json:"started"`
	Ended   time.Time `json:"ended,omitzero"`
	Status  string    `json:"status"`
	Error   string    `json:"error,omitempty"`
	Passed  int       `json:"passed"`
	Failed  int       `json:"failed"`
}

// Case is how a scenario went.
type Case struct {
	Key      string   `json:"key"` // see Key
	Flow     string   `json:"flow"`
	Line     int      `json:"line"`
	OK       bool     `json:"ok"`
	MS       int64    `json:"ms"`
	Failures []string `json:"failures,omitempty"`
}

// Record is what the analysis needs of a run. It has a small file of its own.
type Record struct {
	Summary
	Cases    []Case           `json:"cases,omitempty"`
	Observed []coverage.Point `json:"observed,omitempty"`
}

// Run is one operation, while it goes on and after.
type Run struct {
	Record
	Events []engine.Event `json:"events"`
	Log    string         `json:"log"`
	Report *report.View   `json:"report,omitempty"`

	mu   sync.Mutex
	log  strings.Builder
	subs map[chan Msg]bool
}

// Msg is something new in a run.
type Msg struct {
	Kind string // "start", "event", "log", "end"
	Data any
}

// New starts a run.
func New(source string, req Request) *Run {
	now := nextID()
	return &Run{Record: Record{Summary: Summary{ID: now.Format("20060102-150405.000"), Source: source, Request: req,
		Started: now, Status: Running}}, subs: map[chan Msg]bool{}}
}

var (
	idLock sync.Mutex
	lastID time.Time
)

// nextID is the time, but never the same one twice: the ids have milliseconds.
func nextID() time.Time {
	idLock.Lock()
	defer idLock.Unlock()
	now := time.Now().Truncate(time.Millisecond)
	if !now.After(lastID) {
		now = lastID.Add(time.Millisecond)
	}
	lastID = now
	return now
}

// Queue makes the run wait for its turn, until Start.
func (r *Run) Queue() { r.Status = Queued }

// Start begins a run that was waiting.
func (r *Run) Start() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Status, r.Started = Running, time.Now()
	r.broadcast(Msg{Kind: "start", Data: r.Summary})
}

// going: it has not ended.
func (r *Run) going() bool { return r.Status == Running || r.Status == Queued }

// Key is the name of a scenario in the history: it stays when the lines of its file move.
func Key(root, file, name string) string { return relative(root, file) + "::" + name }

func relative(root, file string) string {
	abs, err := filepath.Abs(file)
	if err != nil {
		return filepath.ToSlash(file)
	}
	if rel, err := filepath.Rel(root, abs); err == nil && !strings.HasPrefix(rel, "..") {
		return filepath.ToSlash(rel)
	}
	return filepath.ToSlash(file)
}

// Write receives the log (commands and their output).
func (r *Run) Write(p []byte) (int, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.log.Write(p)
	r.broadcast(Msg{Kind: "log", Data: string(p)})
	return len(p), nil
}

// Event keeps a live update, with the file as the workspace names it.
func (r *Run) Event(root string, ev engine.Event) {
	if ev.Progress != nil {
		p := *ev.Progress
		if p.File != "" {
			p.File = relative(root, p.File)
		}
		ev.Progress = &p
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Events = append(r.Events, ev)
	r.broadcast(Msg{Kind: "event", Data: ev})
}

// SetResult keeps how the scenarios went. The result changes: its files are those of the workspace.
func (r *Run) SetResult(lw *model.LoadedWorkspace, res *runner.Result, meta report.Meta) {
	seen := coverage.Observed(lw, *res)
	var cases []Case
	for i := range res.Cases {
		c := &res.Cases[i]
		if c.File != "" {
			c.File = relative(lw.Root(), c.File)
		}
		cases = append(cases, Case{Key: c.File + "::" + c.Name, Flow: c.Flow, Line: c.Line, OK: len(c.Failures) == 0,
			MS: c.Duration.Milliseconds(), Failures: c.Failures})
	}
	view := report.Build(*res, meta)
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Cases, r.Observed, r.Passed, r.Failed, r.Report = cases, seen, res.Passed, res.Failed, &view
}

// Finish ends the run.
func (r *Run) Finish(err error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.Ended = time.Now()
	switch {
	case errors.Is(err, engine.ErrCancelled), errors.Is(err, context.Canceled):
		r.Status = Cancelled
	case err != nil:
		r.Status, r.Error = Failed, err.Error()
	case r.Failed > 0:
		r.Status = Failed
	default:
		r.Status = Passed
	}
	r.Log = r.log.String()
	r.broadcast(Msg{Kind: "end", Data: r.Summary})
	for ch := range r.subs {
		close(ch)
	}
	r.subs = map[chan Msg]bool{}
}

// broadcast never blocks the run: a subscriber that cannot keep up loses messages (and will reload).
func (r *Run) broadcast(m Msg) {
	for ch := range r.subs {
		select {
		case ch <- m:
		default:
		}
	}
}

// Subscribe returns what happened so far and a channel with what comes next (nil when the run ended).
func (r *Run) Subscribe() (log string, events []engine.Event, ch chan Msg) {
	r.mu.Lock()
	defer r.mu.Unlock()
	events = append([]engine.Event(nil), r.Events...)
	if !r.going() {
		return r.Log, events, nil
	}
	ch = make(chan Msg, 1024)
	r.subs[ch] = true
	return r.log.String(), events, ch
}

// Unsubscribe stops the updates of a channel.
func (r *Run) Unsubscribe(ch chan Msg) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.subs, ch)
}

// Now is how the run is.
func (r *Run) Now() Summary {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.Summary
}

// Snapshot is a copy safe to encode while the run goes on.
func (r *Run) Snapshot() *Run {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := &Run{Record: r.Record, Events: append([]engine.Event{}, r.Events...), Log: r.Log, Report: r.Report}
	if r.going() {
		out.Log = r.log.String()
	}
	return out
}
