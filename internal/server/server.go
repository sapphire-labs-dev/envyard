package server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/history"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/render"
	"github.com/sapphire-labs-dev/envyard/internal/ui"
)

// Server has the teams.
type Server struct {
	cfg     *Config
	version string
	auth    *auth
	rooms   *rooms
	teams   map[string]*team
}

type team struct {
	ui    *ui.Server
	entry *entry
}

// forSystem is what the cluster needs for itself.
const forSystem = 1 << 30

// New prepares the teams of a configuration.
func New(cfg *Config, version string) (*Server, error) {
	s := &Server{cfg: cfg, version: version, teams: map[string]*team{},
		auth: &auth{users: cfg.Users, sessions: map[string]session{}, secure: cfg.TLS.Cert != "" || strings.HasPrefix(cfg.URL, "https:")}}
	s.rooms = &rooms{keep: cfg.Keep, teams: map[string]*room{}, news: make(chan struct{}), total: once(s.memory), evict: func(ctx context.Context, team string) error {
		s.teams[team].entry.close()
		cl := s.cluster(team)
		if flow, _ := cl.Active(ctx); flow == "" { // its deploy did not get to make it
			return nil
		}
		return cl.DeleteNamespace(ctx)
	}}
	shared := &engine.Shared{Room: func(ctx context.Context, lw *model.LoadedWorkspace, bytes int64, say func(string)) error {
		return s.rooms.take(ctx, strings.TrimPrefix(lw.Workspace.Cluster.Namespace, prefix), bytes, say)
	}}
	for _, name := range model.SortedKeys(cfg.Teams) {
		if err := s.add(name, cfg.Teams[name], shared); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// prefix of the namespaces.
const prefix = "envyard-"

func (s *Server) cluster(team string) execx.Cluster {
	return execx.Cluster{Name: s.cfg.Cluster, Namespace: prefix + team, Out: io.Discard}
}

func (s *Server) add(name string, t Team, shared *engine.Shared) error {
	limit, _ := render.Bytes(cmp.Or(t.Memory, "0"))
	s.rooms.teams[name] = &room{limit: limit}
	e := &entry{open: func(ctx context.Context) (string, func(), error) { return s.entrypoint(ctx, name) }}
	file := s.cfg.path(t.Workspace)
	secrets := ""
	if t.Secrets != "" {
		secrets = s.cfg.path(t.Secrets)
	}
	began := false // the runs of a team go one after the other
	web, err := ui.New(ui.Config{WorkspaceFile: file, Version: s.version, Team: &ui.Team{
		Prepare: func(lw *model.LoadedWorkspace) {
			lw.Workspace.Cluster = model.Cluster{Name: s.cfg.Cluster, Namespace: prefix + name}
		},
		Shared: shared,
		Before: func(ctx context.Context, run *history.Run) error {
			if err := s.rooms.begin(ctx, name); err != nil {
				return err
			}
			began = true
			e.close()
			if !t.Pull {
				return nil
			}
			return pull(ctx, filepath.Dir(file), run)
		},
		After: func(kind string, ok bool) {
			if began {
				s.rooms.end(name, kind, ok)
			}
			began = false
		},
		LocalTag: "envyard-dev-" + name, Builds: t.Builds, Secrets: secrets, Timeout: s.cfg.Timeout, HostPort: t.EntryPort,
	}})
	if err != nil {
		return fmt.Errorf("team %s: %w", name, err)
	}
	s.teams[name] = &team{web, e}
	return nil
}

// pull brings the workspace of a team up to date. It never merges: the folder is not for working in it.
func pull(ctx context.Context, dir string, out io.Writer) error {
	cmd := exec.CommandContext(ctx, "git", "-C", dir, "pull", "--ff-only", "--quiet")
	cmd.Env = append(cmd.Environ(), "GIT_TERMINAL_PROMPT=0")
	fmt.Fprintln(out, "git pull")
	if b, err := cmd.CombinedOutput(); err != nil {
		return model.Errorf("cannot update the workspace: git pull: %s", strings.TrimSpace(string(b)))
	}
	return nil
}

// memory is what the teams share.
func (s *Server) memory(ctx context.Context) (int64, error) {
	if n, ok := render.Bytes(s.cfg.Memory); ok && n > 0 {
		return n, nil
	}
	text, err := s.cluster("").NodeMemory(ctx)
	if err != nil {
		return 0, err
	}
	n, ok := render.Bytes(text)
	if !ok {
		return 0, model.Errorf("the cluster says that it has '%s' of memory: set 'memory' in the configuration of the server", text)
	}
	return n - forSystem, nil
}

// once keeps the first answer that is not an error.
func once(ask func(context.Context) (int64, error)) func(context.Context) (int64, error) {
	var mu sync.Mutex
	known := int64(0)
	return func(ctx context.Context) (int64, error) {
		mu.Lock()
		defer mu.Unlock()
		if known > 0 {
			return known, nil
		}
		n, err := ask(ctx)
		if err == nil {
			known = n
		}
		return n, err
	}
}

// entrypoint reaches the service that a team's environment has as its entrypoint.
func (s *Server) entrypoint(ctx context.Context, name string) (string, func(), error) {
	service, port, err := s.cluster(name).Entrypoint(ctx)
	if err != nil {
		return "", nil, err
	}
	return s.cluster(name).Forward(ctx, service, port)
}

// Run serves until ctx ends.
func (s *Server) Run(ctx context.Context, out io.Writer) error {
	all := s.cluster("")
	release, err := all.Lock(ctx, "envyard server", nil)
	if err != nil {
		return err
	}
	defer release()
	if exists, err := all.Exists(ctx); err != nil {
		return err
	} else if exists {
		s.measure(ctx)
	}

	host, _, _ := net.SplitHostPort(s.cfg.Listen)
	failed := make(chan error, len(s.teams)+1)
	var servers []*http.Server
	serve := func(address string, h http.Handler, main bool) error {
		ln, err := net.Listen("tcp", address)
		if err != nil {
			return model.Errorf("cannot listen on %s: %v", address, err)
		}
		web := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
		servers = append(servers, web)
		go func() {
			if main && s.cfg.TLS.Cert != "" {
				err = web.ServeTLS(ln, s.cfg.path(s.cfg.TLS.Cert), s.cfg.path(s.cfg.TLS.Key))
			} else {
				err = web.Serve(ln)
			}
			if !errors.Is(err, http.ErrServerClosed) {
				failed <- err
			}
		}()
		return nil
	}
	defer func() {
		for _, t := range s.teams {
			t.ui.Close()
			t.entry.close()
		}
		for _, web := range servers {
			_ = web.Close()
		}
	}()
	if err := serve(s.cfg.Listen, s.Handler(), true); err != nil {
		return err
	}
	for _, name := range model.SortedKeys(s.teams) {
		if p := s.cfg.Teams[name].EntryPort; p != 0 {
			if err := serve(net.JoinHostPort(host, strconv.Itoa(p)), s.teams[name].entry, false); err != nil {
				return err
			}
		}
	}
	scheme := "http"
	if s.cfg.TLS.Cert != "" {
		scheme = "https"
	}
	fmt.Fprintf(out, "Envyard server on %s  (cluster %s, teams: %s)\nCtrl+C to stop\n", cmp.Or(s.cfg.URL, scheme+"://"+s.cfg.Listen),
		s.cfg.Cluster, strings.Join(model.SortedKeys(s.teams), ", "))
	select {
	case err := <-failed:
		return err
	case <-ctx.Done():
		fmt.Fprintln(out, "\nstopping...")
		return nil
	}
}

// measure finds the environments that were up before this server started.
func (s *Server) measure(ctx context.Context) {
	for name, r := range s.rooms.teams {
		limits, err := s.cluster(name).Limits(ctx)
		if err != nil {
			log.Printf("team %s: %v", name, err)
			continue
		}
		for _, l := range limits {
			n, _ := render.Bytes(l)
			r.used += n
		}
	}
}

// Handler has the pages, and the UI and the API of each team under /t/<team>/.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, "ok\n") })
	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) { s.page(w, r, false) })
	mux.HandleFunc("POST /login", func(w http.ResponseWriter, r *http.Request) {
		r.Body = http.MaxBytesReader(w, r.Body, 4<<10)
		if !s.auth.login(w, r.PostFormValue("token")) {
			w.WriteHeader(http.StatusUnauthorized)
			s.page(w, r, true)
			return
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	mux.HandleFunc("POST /logout", func(w http.ResponseWriter, r *http.Request) {
		s.auth.logout(w, r)
		http.Redirect(w, r, "/", http.StatusSeeOther)
	})
	mux.HandleFunc("/t/{team}/", s.ofTeam)

	same := http.NewCrossOriginProtection() // no other page can act for who is logged in
	if s.cfg.URL != "" {
		_ = same.AddTrustedOrigin(strings.TrimSuffix(s.cfg.URL, "/")) // Load checked it
	}
	h := same.Handler(mux)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Security-Policy", "frame-ancestors 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "same-origin")
		h.ServeHTTP(w, r)
	})
}

func (s *Server) page(w http.ResponseWriter, r *http.Request, wrong bool) {
	user := s.auth.user(r)
	var in []string
	for _, name := range model.SortedKeys(s.teams) {
		if user != "" && s.cfg.Users[user].in(name) {
			in = append(in, name)
		}
	}
	w.Header().Set("Cache-Control", "no-store")
	if err := pages.Execute(w, map[string]any{"User": user, "Teams": in, "Wrong": wrong}); err != nil {
		log.Print(err)
	}
}

// ofTeam lets the people of a team in. For the others there is no such team.
func (s *Server) ofTeam(w http.ResponseWriter, r *http.Request) {
	name := r.PathValue("team")
	user := s.auth.user(r)
	base := "/t/" + name
	if user == "" {
		if strings.HasPrefix(r.URL.Path, base+"/api/") {
			w.Header().Set("WWW-Authenticate", "Bearer")
			http.Error(w, `{"error":"log in, or send the token: Authorization: Bearer <token>"}`, http.StatusUnauthorized)
			return
		}
		http.Redirect(w, r, "/", http.StatusSeeOther)
		return
	}
	t := s.teams[name]
	if t == nil || !s.cfg.Users[user].in(name) {
		http.Error(w, `{"error":"you are not in this team"}`, http.StatusForbidden)
		return
	}
	http.StripPrefix(base, t.ui.Handler()).ServeHTTP(w, ui.WithUser(r, user))
}
