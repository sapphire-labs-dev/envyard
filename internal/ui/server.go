// Package ui serves `envyard ui`: a local web app (embedded in the binary) to see the workspace as a map,
// run flows with a live pipeline and browse past runs. It listens on 127.0.0.1 only.
package ui

import (
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/fetch"
	"github.com/sapphire-labs-dev/envyard/internal/gitcache"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/report"
)

//go:embed all:dist
var dist embed.FS

// Config of the server.
type Config struct {
	WorkspaceFile string
	Version       string
	Addr          string // host:port; the host must be a loopback address
}

// Server is the UI backend.
type Server struct {
	cfg     Config
	history *history

	mu     sync.Mutex
	active *Run // one operation drives the cluster at a time
}

// New creates the server; runs are kept next to the workspace in .envyard/runs.
func New(cfg Config) (*Server, error) {
	abs, err := filepath.Abs(cfg.WorkspaceFile)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(abs); err != nil {
		return nil, model.Errorf("workspace file %s not found (use -w)", cfg.WorkspaceFile)
	}
	cfg.WorkspaceFile = abs
	return &Server{cfg: cfg, history: openHistory(filepath.Join(filepath.Dir(abs), ".envyard", "runs"))}, nil
}

// Handler routes the API and the embedded app.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/info", s.info)
	mux.HandleFunc("GET /api/workspace", s.workspace)
	mux.HandleFunc("GET /api/plan", s.plan)
	mux.HandleFunc("GET /api/cluster", s.cluster)
	mux.HandleFunc("GET /api/runs", s.listRuns)
	mux.HandleFunc("POST /api/runs", s.startRun)
	mux.HandleFunc("GET /api/runs/{id}", s.getRun)
	mux.HandleFunc("DELETE /api/runs/{id}", s.deleteRun)
	mux.HandleFunc("GET /api/runs/{id}/stream", s.stream)
	mux.HandleFunc("GET /api/runs/{id}/report.html", s.reportHTML)
	mux.Handle("/", s.static())
	return guard(mux)
}

// guard protects a server that can run commands on this machine from other web pages: requests must be
// addressed to localhost (no DNS rebinding), state changes must come from this app (no CSRF) and no other page may show
// it in a frame (no clickjacking).
func guard(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "frame-ancestors 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		host, _, err := net.SplitHostPort(r.Host)
		if err != nil {
			host = r.Host
		}
		if host != "localhost" && host != "127.0.0.1" && host != "::1" {
			http.Error(w, "forbidden host", http.StatusForbidden)
			return
		}
		if r.Method != http.MethodGet && r.Method != http.MethodHead {
			if o := r.Header.Get("Origin"); o != "" && o != "http://"+r.Host {
				http.Error(w, "forbidden origin", http.StatusForbidden)
				return
			}
			if !strings.HasPrefix(r.Header.Get("Content-Type"), "application/json") && r.Method == http.MethodPost {
				http.Error(w, "expected application/json", http.StatusUnsupportedMediaType)
				return
			}
		}
		next.ServeHTTP(w, r)
	})
}

func (s *Server) static() http.Handler {
	sub, err := fs.Sub(dist, "dist")
	if err != nil {
		panic(err)
	}
	files := http.FileServerFS(sub)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, err := fs.Stat(sub, "index.html"); err != nil {
			http.Error(w, "the UI was not built into this binary: run 'npm run build' in ui/ and rebuild", http.StatusNotFound)
			return
		}
		files.ServeHTTP(w, r)
	})
}

func (s *Server) info(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, map[string]string{"version": s.cfg.Version, "workspace": s.cfg.WorkspaceFile})
}

func (s *Server) workspace(w http.ResponseWriter, r *http.Request) {
	_, _, v, err := s.loadAll(load.Options{Refs: refsFrom(r)})
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, v)
}

// plan answers "what would run for real in this flow?" with the options of the run form.
func (s *Server) plan(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	lw, cat, _, err := s.loadAll(load.Options{Refs: refsFrom(r)})
	if err == nil && cat == nil {
		err = model.Errorf("the workspace has errors; see the map")
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	fl, err := cat.Get(q.Get("flow"))
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	p, err := engine.PlanFor(lw, fl, plan.Options{Local: list(q.Get("local")), With: list(q.Get("with")),
		Mock: list(q.Get("mock")), ImageTag: q.Get("tag")})
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, engine.ViewOf(p))
}

func (s *Server) cluster(w http.ResponseWriter, _ *http.Request) {
	lw, err := load.File(s.cfg.WorkspaceFile) // the browser asks this all the time
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	cl := execx.Cluster{Name: lw.Workspace.Cluster.Name}
	out := map[string]any{"name": cl.Name, "problems": engine.CheckTools(nil)}
	if exists, err := cl.Exists(); err != nil {
		out["exists"], out["problems"] = false, append(engine.CheckTools(nil), err.Error())
	} else if exists {
		out["exists"] = true
		out["activeFlow"] = cl.ActiveFlow()
	} else {
		out["exists"] = false
	}
	s.mu.Lock()
	if s.active != nil {
		out["busy"] = s.active.ID
	}
	s.mu.Unlock()
	writeJSON(w, out)
}

func (s *Server) listRuns(w http.ResponseWriter, _ *http.Request) { writeJSON(w, s.history.list()) }

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	run := s.history.get(r.PathValue("id"))
	if run == nil {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, run.snapshot())
}

func (s *Server) deleteRun(w http.ResponseWriter, r *http.Request) {
	if err := s.history.delete(r.PathValue("id")); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) reportHTML(w http.ResponseWriter, r *http.Request) {
	run := s.history.get(r.PathValue("id")) // only known ids become file names
	if run == nil {
		http.NotFound(w, r)
		return
	}
	http.ServeFile(w, r, s.history.reportFile(run.ID))
}

// stream sends what happened so far, then live updates, as server-sent events.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	run := s.history.get(r.PathValue("id"))
	if run == nil {
		http.NotFound(w, r)
		return
	}
	fl, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	send := func(kind string, data any) {
		b, _ := json.Marshal(data)
		fmt.Fprintf(w, "event: %s\ndata: %s\n\n", kind, b)
	}
	log, events, ch := run.subscribe()
	if log != "" {
		send("log", log)
	}
	for _, ev := range events {
		send("event", ev)
	}
	if ch == nil {
		send("end", run.summary())
		fl.Flush()
		return
	}
	defer run.unsubscribe(ch)
	fl.Flush()
	ping := time.NewTicker(20 * time.Second)
	defer ping.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ping.C:
			fmt.Fprint(w, ": ping\n\n")
			fl.Flush()
		case m, ok := <-ch:
			if !ok {
				return
			}
			send(m.Kind, m.Data)
			fl.Flush()
			if m.Kind == "end" {
				return
			}
		}
	}
}

func (s *Server) startRun(w http.ResponseWriter, r *http.Request) {
	var req runRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	switch req.Kind {
	case "test", "up", "down":
	default:
		writeError(w, http.StatusBadRequest, fmt.Errorf("unknown operation %q", req.Kind))
		return
	}
	if (req.Kind == "up") && req.Flow == "" {
		writeError(w, http.StatusBadRequest, errors.New("choose a flow"))
		return
	}
	s.mu.Lock()
	if s.active != nil {
		busy := s.active.ID
		s.mu.Unlock()
		writeError(w, http.StatusConflict, fmt.Errorf("run %s is still going; wait for it to finish", busy))
		return
	}
	run := newRun(req)
	s.active = run
	s.mu.Unlock()
	s.history.add(run)
	go s.execute(run)
	writeJSON(w, run.summary())
}

// execute runs one operation; the cluster tools write to the run's log while it lasts.
func (s *Server) execute(run *Run) {
	defer func() {
		s.mu.Lock()
		s.active = nil
		s.mu.Unlock()
	}()
	prevOut, prevWarn := execx.Out, gitcache.Warnings
	execx.Out, gitcache.Warnings, fetch.Warnings = run, run, run
	defer func() { execx.Out, gitcache.Warnings, fetch.Warnings = prevOut, prevWarn, prevWarn }()
	gitcache.NewRun()
	fetch.NewRun()

	err := s.operate(run)
	if err != nil {
		fmt.Fprintf(run, "\nerror: %v\n", err)
	}
	run.finish(err)
	if _, err := model.WorkDir(filepath.Dir(s.cfg.WorkspaceFile)); err != nil {
		fmt.Fprintln(os.Stderr, "cannot save run:", err)
	}
	if err := s.history.save(run); err != nil {
		fmt.Fprintln(os.Stderr, "cannot save run:", err)
	}
}

func (s *Server) operate(run *Run) (err error) {
	defer func() { // a bug must not take the UI down
		if p := recover(); p != nil {
			err = fmt.Errorf("internal error: %v", p)
		}
	}()
	req := run.Request
	if problems := engine.CheckTools(nil); len(problems) > 0 {
		return model.Errorf("%s (run 'envyard doctor')", strings.Join(problems, "; "))
	}
	var only []string
	if req.Flow != "" {
		only = []string{req.Flow}
	}
	lw, cat, v, err := s.loadAll(load.Options{Refs: req.Refs}, only...)
	if err != nil {
		return err
	}
	if len(v.Errors) > 0 {
		return model.Errorf("workspace: %s", strings.Join(v.Errors, "; "))
	}
	what := strings.TrimSpace("envyard ui: " + req.Kind + " " + req.Flow)
	eng := &engine.Engine{Version: s.cfg.Version, Out: run, What: what, OnEvent: func(ev engine.Event) {
		if ev.Progress != nil {
			ev.Progress.File = relPath(lw.Root(), ev.Progress.File)
		}
		run.event(ev)
	}}
	popt := plan.Options{Local: req.Local, With: req.With, Mock: req.Mock, Tags: map[string]string{}}
	for svc, tag := range req.Tags {
		if svc == "" {
			popt.ImageTag = tag
		} else {
			popt.Tags[svc] = tag
		}
	}

	switch req.Kind {
	case "down":
		existed, err := eng.Down(lw)
		if err == nil && !existed {
			fmt.Fprintf(run, "cluster '%s' does not exist; nothing to do\n", lw.Workspace.Cluster.Name)
		}
		return err
	}

	if bad := cat.Errors(req.Flow); len(bad) > 0 {
		return model.Errorf("the scenarios have %d error(s); fix them first (see Check)", len(bad))
	}
	flows := cat.Names()
	if req.Flow != "" {
		flows = []string{req.Flow}
	}
	if req.Kind == "up" {
		fl, err := cat.Get(req.Flow)
		if err != nil {
			return err
		}
		p, err := engine.PlanFor(lw, fl, popt)
		if err != nil {
			return err
		}
		run.event(engine.Event{Type: "plan", Flow: fl.Name, Plan: engine.ViewOf(p)})
		_, _, err = eng.Up(lw, p, req.SkipBuild, "300s")
		return err
	}

	res, modes, err := eng.Test(lw, cat, flows, engine.TestOptions{Plan: popt, Timeout: "300s",
		SkipBuild: req.SkipBuild, SkipDeploy: req.SkipDeploy, Reset: req.Reset})
	for i := range res.Cases {
		res.Cases[i].File = relPath(lw.Root(), res.Cases[i].File)
	}
	meta := report.Meta{Workspace: lw.Workspace.Name, Generated: time.Now(), Modes: modes}
	view := report.Build(res, meta)
	run.mu.Lock()
	run.Passed, run.Failed, run.Report = res.Passed, res.Failed, &view
	run.mu.Unlock()
	if len(res.Cases) > 0 {
		if werr := report.Write(s.history.reportFile(run.ID), res, meta); werr != nil {
			fmt.Fprintln(run, "cannot write the HTML report:", werr)
		}
	}
	fmt.Fprintf(run, "\n%d scenario(s): %d passed, %d failed\n", res.Passed+res.Failed, res.Passed, res.Failed)
	return err
}

func refsFrom(r *http.Request) map[string]string {
	out := map[string]string{}
	for _, kv := range list(r.URL.Query().Get("ref")) {
		if svc, ref, ok := strings.Cut(kv, "="); ok {
			out[svc] = ref
		}
	}
	return out
}

func list(v string) []string {
	var out []string
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func relPath(root, p string) string {
	if r, err := filepath.Rel(root, p); err == nil && !strings.HasPrefix(r, "..") {
		return filepath.ToSlash(r)
	}
	return p
}

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}
