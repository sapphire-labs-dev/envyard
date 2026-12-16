// Package ui serves `envyard ui`: a local web app (embedded in the binary) to see the workspace as a map,
// run flows with a live pipeline and browse past runs. It listens on 127.0.0.1 only.
package ui

import (
	"context"
	"embed"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/coverage"
	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/history"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
	"github.com/sapphire-labs-dev/envyard/internal/report"
)

//go:embed all:dist
var dist embed.FS

// Config of the server.
type Config struct {
	WorkspaceFile string
	Version       string
	// Team is for a server that many people use; nil: it is for who runs it, on this machine only.
	Team *Team
}

// Team is how the workspace of a team runs in a server.
type Team struct {
	// Prepare changes the workspace once it is read: its cluster and its namespace.
	Prepare func(*model.LoadedWorkspace)
	Shared  *engine.Shared
	// Before runs at the start of each run. After, at its end: ok is false when it did not end well.
	Before func(ctx context.Context, run *history.Run) error
	After  func(kind string, ok bool)
	// LocalTag is for the images that are built here; without Builds, nobody can ask for that.
	LocalTag string
	Builds   bool
	Secrets  string        // file with the {{secret.NAME}} of the team
	Timeout  time.Duration // of a run; 0: none
	HostPort int           // where the entrypoint answers; 0: nowhere
}

type userKey struct{}

// WithUser says who makes a request.
func WithUser(r *http.Request, name string) *http.Request {
	return r.WithContext(context.WithValue(r.Context(), userKey{}, name))
}

// maxQueue is how many runs can wait.
const maxQueue = 50

// turn is a run that waits or goes on.
type turn struct {
	run    *history.Run
	ctx    context.Context
	cancel context.CancelFunc
}

// Server is the UI backend.
type Server struct {
	cfg     Config
	history *history.Store
	sources load.Sources // what the map shows, and then the runs

	life context.Context // of the runs
	end  context.CancelFunc

	mu    sync.Mutex
	queue []*turn // one operation drives the cluster at a time: the first one
	runs  sync.WaitGroup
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
	life, end := context.WithCancel(context.Background())
	return &Server{cfg: cfg, history: history.Open(filepath.Dir(abs)), life: life, end: end}, nil
}

// Close cancels the run that is going on, if any, and waits for it to stop.
func (s *Server) Close() {
	s.mu.Lock() // no run starts after this
	s.end()
	s.mu.Unlock()
	s.runs.Wait()
}

// Handler routes the API and the embedded app.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/info", s.info)
	mux.HandleFunc("GET /api/workspace", s.workspace)
	mux.HandleFunc("GET /api/plan", s.plan)
	mux.HandleFunc("GET /api/cluster", s.cluster)
	mux.HandleFunc("GET /api/pods", s.pods)
	mux.HandleFunc("GET /api/tags", s.tags)
	mux.HandleFunc("GET /api/runs", s.listRuns)
	mux.HandleFunc("POST /api/runs", s.startRun)
	mux.HandleFunc("GET /api/runs/{id}", s.getRun)
	mux.HandleFunc("DELETE /api/runs/{id}", s.deleteRun)
	mux.HandleFunc("POST /api/runs/{id}/cancel", s.cancelRun)
	mux.HandleFunc("GET /api/runs/{id}/stream", s.stream)
	mux.HandleFunc("GET /api/runs/{id}/report.html", s.reportHTML)
	mux.HandleFunc("GET /api/runs/{id}/junit.xml", s.junit)
	mux.HandleFunc("GET /api/runs/{id}/bug", s.bug)
	mux.HandleFunc("GET /api/insights", s.insights)
	mux.HandleFunc("GET /api/coverage", s.coverage)
	mux.Handle("/", s.static())
	if s.cfg.Team != nil {
		return mux // who serves it protects it
	}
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

func (s *Server) info(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"version": s.cfg.Version, "workspace": s.cfg.WorkspaceFile, "builds": true}
	if t := s.cfg.Team; t != nil {
		user, _ := r.Context().Value(userKey{}).(string)
		out["workspace"], out["user"], out["builds"] = filepath.Base(s.cfg.WorkspaceFile), user, t.Builds
	}
	writeJSON(w, out)
}

func (s *Server) workspace(w http.ResponseWriter, r *http.Request) {
	_, _, v, err := s.loadAll(r.Context(), load.Options{Refs: refsFrom(r)})
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, v)
}

// plan answers "what would run for real in this flow?" with the options of the run form.
func (s *Server) plan(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	lw, cat, _, err := s.loadAll(r.Context(), load.Options{Refs: refsFrom(r)})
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

func (s *Server) cluster(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	lw, err := load.File(s.cfg.WorkspaceFile) // the browser asks this all the time
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if t := s.cfg.Team; t != nil {
		t.Prepare(lw)
	}
	cl := execx.ClusterOf(lw.Workspace.Cluster, nil)
	out := map[string]any{"name": cl.Name, "problems": engine.CheckTools(ctx)}
	if exists, err := cl.Exists(ctx); err != nil {
		out["exists"], out["problems"] = false, append(engine.CheckTools(ctx), err.Error())
	} else if exists {
		out["exists"] = true
		out["activeFlow"], _ = cl.Active(ctx)
		if s.cfg.Team == nil {
			out["hostPort"] = cl.HostPort(ctx, render.EntrypointNodePort)
		} else {
			out["hostPort"] = s.cfg.Team.HostPort
		}
	} else {
		out["exists"] = false
	}
	s.mu.Lock()
	if len(s.queue) > 0 {
		out["busy"], out["queued"] = s.queue[0].run.ID, len(s.queue)-1
	}
	s.mu.Unlock()
	writeJSON(w, out)
}

// pods are those of the environment. It is only to look at: nothing here changes the cluster.
func (s *Server) pods(w http.ResponseWriter, r *http.Request) {
	lw, err := load.File(s.cfg.WorkspaceFile)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	if t := s.cfg.Team; t != nil {
		t.Prepare(lw)
	}
	cl := execx.ClusterOf(lw.Workspace.Cluster, nil)
	if exists, err := cl.Exists(r.Context()); err != nil || !exists {
		writeJSON(w, []execx.Pod{})
		return
	}
	pods, err := cl.Pods(r.Context())
	if err != nil {
		writeError(w, http.StatusBadGateway, err)
		return
	}
	writeJSON(w, pods)
}

// tags are the versions of the image of a service. A team does not see them: this machine would ask with its own logins.
func (s *Server) tags(w http.ResponseWriter, r *http.Request) {
	out := map[string]any{"tags": []string{}, "problem": ""}
	if s.cfg.Team != nil {
		writeJSON(w, out)
		return
	}
	lw, _, _, err := s.loadAll(r.Context(), load.Options{Refs: refsFrom(r)})
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	svc, err := lw.Service(r.URL.Query().Get("service"))
	if err != nil {
		writeError(w, http.StatusNotFound, err)
		return
	}
	if img := svc.Manifest.Image; img != nil && img.Repository != "" {
		tags, problem := (execx.Docker{}).Tags(r.Context(), img.Repository)
		out["tags"], out["problem"] = nonNil(tags), problem
	}
	writeJSON(w, out)
}

func (s *Server) listRuns(w http.ResponseWriter, _ *http.Request) { writeJSON(w, s.history.List()) }

func (s *Server) getRun(w http.ResponseWriter, r *http.Request) {
	run := s.history.Get(r.PathValue("id"))
	if run == nil {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, run.Snapshot())
}

func (s *Server) deleteRun(w http.ResponseWriter, r *http.Request) {
	if err := s.history.Delete(r.PathValue("id")); err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// cancelRun asks a run to stop. It ends a moment later, as the stream tells.
func (s *Server) cancelRun(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	i := slices.IndexFunc(s.queue, func(t *turn) bool { return t.run.ID == r.PathValue("id") })
	var t *turn
	if i >= 0 {
		t = s.queue[i]
	}
	if i > 0 { // it has not started
		s.queue = slices.Delete(s.queue, i, i+1)
	}
	s.mu.Unlock()
	if t == nil {
		writeError(w, http.StatusConflict, errors.New("this run is not going on"))
		return
	}
	fmt.Fprintln(t.run, "\ncancelling...")
	t.cancel()
	if i > 0 {
		s.finish(t.run, engine.ErrCancelled)
	}
	writeJSON(w, t.run.Now())
}

// junit is the report that CI servers understand.
func (s *Server) junit(w http.ResponseWriter, r *http.Request) {
	run := s.history.Get(r.PathValue("id"))
	if run == nil {
		http.NotFound(w, r)
		return
	}
	http.ServeFile(w, r, s.history.JUnitFile(run.ID))
}

func (s *Server) reportHTML(w http.ResponseWriter, r *http.Request) {
	run := s.history.Get(r.PathValue("id")) // only known ids become file names
	if run == nil {
		http.NotFound(w, r)
		return
	}
	http.ServeFile(w, r, s.history.ReportFile(run.ID))
}

// bug is a scenario of a run as a bug report.
func (s *Server) bug(w http.ResponseWriter, r *http.Request) {
	run := s.history.Get(r.PathValue("id"))
	if run == nil {
		http.NotFound(w, r)
		return
	}
	text, ok := run.Snapshot().Bug(r.URL.Query().Get("scenario"))
	if !ok {
		http.NotFound(w, r)
		return
	}
	writeJSON(w, map[string]string{"markdown": text})
}

func (s *Server) insights(w http.ResponseWriter, _ *http.Request) {
	lw, err := load.File(s.cfg.WorkspaceFile)
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, s.history.Insights(lw.Workspace.Failures))
}

func (s *Server) coverage(w http.ResponseWriter, r *http.Request) {
	lw, cat, _, err := s.loadAll(r.Context(), load.Options{})
	if err == nil && cat == nil {
		err = model.Errorf("the workspace has errors; see the map")
	}
	if err != nil {
		writeError(w, http.StatusBadRequest, err)
		return
	}
	writeJSON(w, coverage.Of(lw, cat, s.history.Observed()))
}

// stream sends what happened so far, then live updates, as server-sent events.
func (s *Server) stream(w http.ResponseWriter, r *http.Request) {
	run := s.history.Get(r.PathValue("id"))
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
	log, events, ch := run.Subscribe()
	if log != "" {
		send("log", log)
	}
	for _, ev := range events {
		send("event", ev)
	}
	if ch == nil {
		send("end", run.Now())
		fl.Flush()
		return
	}
	defer run.Unsubscribe(ch)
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
	var req history.Request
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
	if t := s.cfg.Team; t != nil && len(req.Local) > 0 && !t.Builds {
		writeError(w, http.StatusForbidden, errors.New("this server does not build services: choose published images (tags)"))
		return
	}
	run := history.New("ui", req)
	run.By, _ = r.Context().Value(userKey{}).(string)
	run.Queue()
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.life.Err() != nil {
		writeError(w, http.StatusServiceUnavailable, errors.New("envyard is stopping"))
		return
	}
	if len(s.queue) > maxQueue {
		writeError(w, http.StatusTooManyRequests, errors.New("too many runs are waiting"))
		return
	}
	ctx, cancel := context.WithCancel(s.life)
	s.queue = append(s.queue, &turn{run, ctx, cancel})
	s.history.Add(run)
	if len(s.queue) == 1 {
		s.runs.Go(s.work)
	} else {
		fmt.Fprintf(run, "waiting: %d run(s) go first\n", len(s.queue)-1)
	}
	writeJSON(w, run.Now())
}

// work runs what is in the queue, in order, until it is empty.
func (s *Server) work() {
	s.mu.Lock()
	defer s.mu.Unlock()
	for len(s.queue) > 0 { // whoever makes it longer than empty starts another of these
		t := s.queue[0]
		s.mu.Unlock()
		s.execute(t.ctx, t.run)
		t.cancel()
		s.mu.Lock()
		s.queue = s.queue[1:]
	}
}

// execute runs one operation; the cluster tools write to the run's log while it lasts.
func (s *Server) execute(ctx context.Context, run *history.Run) {
	run.Start()
	team := s.cfg.Team
	limited := ctx
	if team != nil && team.Timeout > 0 {
		var cancel context.CancelFunc
		limited, cancel = context.WithTimeout(ctx, team.Timeout)
		defer cancel()
	}
	err := ctx.Err()
	if err == nil && team != nil && team.Before != nil {
		err = team.Before(limited, run)
	}
	if err == nil {
		s.sources.Refresh() // to test what is there now, not what the map shows
		err = s.operate(limited, run)
	}
	switch {
	case ctx.Err() != nil && err != nil:
		err = engine.ErrCancelled // also when it was still reading the workspace
	case limited.Err() != nil && err != nil:
		err = model.Errorf("it took more than %s, which is the limit of this server", team.Timeout)
	}
	if err != nil && !errors.Is(err, engine.ErrCancelled) {
		fmt.Fprintf(run, "\nerror: %v\n", err)
	}
	if team != nil && team.After != nil {
		team.After(run.Request.Kind, err == nil)
	}
	s.finish(run, err)
}

func (s *Server) finish(run *history.Run, err error) {
	run.Finish(err)
	if err := s.history.Save(run); err != nil {
		fmt.Fprintln(os.Stderr, "cannot save run:", err)
	}
}

func (s *Server) operate(ctx context.Context, run *history.Run) (err error) {
	defer func() { // a bug must not take the UI down
		if p := recover(); p != nil {
			err = fmt.Errorf("internal error: %v", p)
		}
	}()
	req := run.Request
	if problems := engine.CheckTools(ctx); len(problems) > 0 {
		return model.Errorf("%s (run 'envyard doctor')", strings.Join(problems, "; "))
	}
	var only []string
	if req.Flow != "" {
		only = []string{req.Flow}
	}
	lw, cat, v, err := s.loadAll(ctx, load.Options{Refs: req.Refs, Warnings: run}, only...)
	if err != nil {
		return err
	}
	if len(v.Errors) > 0 {
		return model.Errorf("workspace: %s", strings.Join(v.Errors, "; "))
	}
	what := strings.TrimSpace("envyard ui: " + req.Kind + " " + req.Flow)
	eng := &engine.Engine{Version: s.cfg.Version, Out: run, What: what, OnEvent: func(ev engine.Event) { run.Event(lw.Root(), ev) }}
	if t := s.cfg.Team; t != nil {
		eng.Shared, eng.Secrets = t.Shared, t.Secrets
	}
	popt := plan.Options{LocalTag: s.localTag(), Local: req.Local, With: req.With, Mock: req.Mock, Tags: map[string]string{}}
	for svc, tag := range req.Tags {
		if svc == "" {
			popt.ImageTag = tag
		} else {
			popt.Tags[svc] = tag
		}
	}

	switch req.Kind {
	case "down":
		existed, err := eng.Down(ctx, lw)
		if err == nil && !existed {
			fmt.Fprintln(run, "nothing is up; nothing to do")
		}
		return err
	}

	flows := cat.Names()
	if req.Flow != "" {
		flows = []string{req.Flow}
	}
	deploy := engine.DeployOptions{Timeout: engine.DefaultTimeout, SkipBuild: req.SkipBuild}
	if req.Kind == "up" {
		fl, err := cat.Get(req.Flow)
		if err != nil {
			return err
		}
		p, err := engine.PlanFor(lw, fl, popt)
		if err != nil {
			return err
		}
		run.Event(lw.Root(), engine.Event{Type: "plan", Flow: fl.Name, Plan: engine.ViewOf(p)})
		_, err = eng.Up(ctx, lw, p, deploy)
		return err
	}

	chosen, flows, err := s.history.Choose(cat, flows, req)
	if err != nil {
		return err
	}
	if len(flows) == 0 {
		fmt.Fprintln(run, "no scenario failed the last time that it ran")
		return nil
	}
	res, modes, err := eng.Test(ctx, lw, cat, flows, engine.TestOptions{Only: chosen, Plan: popt, Deploy: deploy, SkipDeploy: req.SkipDeploy, Reset: req.Reset,
		Together: req.Together && req.Flow == ""})
	meta := report.Meta{Workspace: lw.Workspace.Name, Generated: time.Now(), Modes: modes}
	run.SetResult(lw, &res, meta)
	if len(res.Cases) > 0 {
		if werr := report.Write(s.history.ReportFile(run.ID), res, meta); werr != nil {
			fmt.Fprintln(run, "cannot write the HTML report:", werr)
		}
		if werr := report.WriteJUnit(s.history.JUnitFile(run.ID), res); werr != nil {
			fmt.Fprintln(run, "cannot write the JUnit report:", werr)
		}
	}
	fmt.Fprintf(run, "\n%d scenario(s): %d passed, %d failed\n", res.Passed+res.Failed, res.Passed, res.Failed)
	return err
}

func (s *Server) localTag() string {
	if s.cfg.Team == nil {
		return ""
	}
	return s.cfg.Team.LocalTag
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

func writeJSON(w http.ResponseWriter, v any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
}
