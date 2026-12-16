package ui

import (
	"cmp"
	"context"
	"path/filepath"
	"slices"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

// workspaceView is what the browser needs to draw the map and the run screen.
type workspaceView struct {
	Name        string        `json:"name"`
	File        string        `json:"file"`
	Cluster     string        `json:"cluster"`
	HostPort    int           `json:"hostPort"`
	Registry    bool          `json:"registry"`
	ImageTag    string        `json:"imageTag"`
	Services    []serviceView `json:"services"`
	Flows       []flowView    `json:"flows"`
	Diagnostics []diagView    `json:"diagnostics"`
	Warnings    []string      `json:"warnings"`
	Errors      []string      `json:"errors"` // workspace validation errors
}

type serviceView struct {
	Name      string         `json:"name"`
	Source    string         `json:"source"`
	Git       bool           `json:"git"`
	Image     string         `json:"image"`
	Build     string         `json:"build"`
	Tag       string         `json:"tag"`  // of the published image
	Port      int            `json:"port"` // 0: a worker
	OpenAPI   string         `json:"openapi"`
	Publishes []addressView  `json:"publishes"`
	Consumes  []consumedView `json:"consumes"`
	Calls     []string       `json:"calls"`
	Infra     []string       `json:"infra"`
	Mockable  bool           `json:"mockable"`
}

// addressView is a topic, queue or exchange and the broker that has it.
type addressView struct {
	Broker string `json:"broker"`
	Name   string `json:"name"`
}

// consumedView is what a service reads and, for a RabbitMQ queue, the exchanges that send messages to it.
type consumedView struct {
	addressView
	Feeds []addressView `json:"feeds"`
}

type flowView struct {
	Name         string     `json:"name"`
	Participants []string   `json:"participants"`
	Topics       []string   `json:"topics"`
	Entrypoint   string     `json:"entrypoint"`
	Errors       int        `json:"errors"`
	Files        []fileView `json:"files"`
}

type fileView struct {
	Path      string         `json:"path"`
	Scenarios []scenarioView `json:"scenarios"`
}

type scenarioView struct {
	Name   string     `json:"name"`
	Line   int        `json:"line"`
	Row    int        `json:"row"` // of its table of Examples; 0: none
	Steps  []stepView `json:"steps"`
	Errors []string   `json:"errors"`
}

type stepView struct {
	Line int    `json:"line"`
	Role string `json:"role"` // mock, when, then
	Text string `json:"text"`
}

type diagView struct {
	File    string `json:"file"`
	Line    int    `json:"line"`
	Warning bool   `json:"warning"`
	Msg     string `json:"msg"`
}

// loadAll loads the workspace and its .flowyard files. Validation problems are returned in the view (the
// map is still useful with a broken scenario); only an unreadable workspace is an error.
func (s *Server) loadAll(ctx context.Context, opt load.Options, flows ...string) (*model.LoadedWorkspace, *flowyard.Catalog, *workspaceView, error) {
	opt.Sources = &s.sources
	opt.NoLinks = s.cfg.Team != nil && !s.cfg.Team.Builds
	lw, err := load.WorkspaceWith(ctx, s.cfg.WorkspaceFile, opt)
	if err != nil {
		return nil, nil, nil, err
	}
	if t := s.cfg.Team; t != nil {
		t.Prepare(lw)
	}
	v := &workspaceView{Services: []serviceView{}, Flows: []flowView{}, Diagnostics: []diagView{}, Name: lw.Workspace.Name, File: lw.File, Cluster: lw.Workspace.Cluster.Name,
		HostPort: lw.Workspace.Cluster.HostPort, Registry: lw.Workspace.Registry.Local,
		ImageTag: lw.Workspace.Defaults.ImageTag}
	r := load.Validate(lw)
	v.Warnings, v.Errors = nonNil(r.Warnings), nonNil(r.Errors)
	routes := routesOf(lw)
	for _, name := range lw.Names() {
		v.Services = append(v.Services, viewOfService(lw, routes, lw.Services[name]))
	}
	if !r.OK() {
		return lw, nil, v, nil
	}
	root := lw.Root()
	relTo := func(p string) string {
		if r, err := filepath.Rel(root, p); err == nil && !strings.HasPrefix(r, "..") {
			return filepath.ToSlash(r)
		}
		return p
	}
	cat, err := flowyard.Load(lw, []string{root}, func(p string) string { return p }, flows...)
	if err != nil {
		return lw, nil, v, err
	}
	for _, d := range cat.Diagnostics {
		v.Diagnostics = append(v.Diagnostics, diagView{File: relTo(d.File), Line: d.Line, Warning: d.Warning, Msg: d.Msg})
	}
	for _, name := range cat.Names() {
		fl := cat.Flows[name]
		fv := flowView{Name: name, Participants: nonNil(fl.Participants()), Topics: nonNil(slices.Concat(fl.Topics(model.Kafka), fl.Topics(model.RabbitMQ), fl.Topics(model.SQS))),
			Entrypoint: fl.Entrypoint(), Errors: len(cat.Errors(name))}
		for _, f := range fl.Files {
			fv.Files = append(fv.Files, viewOfFile(f, relTo(f.Path)))
		}
		v.Flows = append(v.Flows, fv)
	}
	return lw, cat, v, nil
}

func viewOfService(lw *model.LoadedWorkspace, r *routes, s *model.LoadedService) serviceView {
	m := s.Manifest
	v := serviceView{Name: s.Name, Source: s.Source, Git: !s.FromPath && strings.HasPrefix(s.Source, "git "),
		Port: m.Port, OpenAPI: m.OpenAPIPath(), Mockable: m.Mockable(), Publishes: []addressView{}, Consumes: []consumedView{},
		Calls: model.SortedKeys(m.Requires.Services), Infra: model.SortedKeys(m.Requires.Infra)}
	if m.Image != nil {
		v.Image = m.Image.Repository
		v.Tag = cmp.Or(lw.Workspace.Services[s.Name].Version, lw.Workspace.Defaults.ImageTag)
		if m.Image.Build != nil {
			v.Build = m.Image.Build.Type
		}
	}
	for _, e := range m.Provides.Events {
		v.Publishes = append(v.Publishes, addressView(e.Address()))
	}
	for _, c := range m.Consumes {
		v.Consumes = append(v.Consumes, consumedView{addressView(c.Address()), r.feeds(c)})
	}
	return v
}

func viewOfFile(f *flowyard.File, path string) fileView {
	fv := fileView{Path: path, Scenarios: []scenarioView{}}
	for _, s := range f.Scenarios {
		sv := scenarioView{Name: s.Name, Line: s.Line, Row: s.Row, Steps: []stepView{}, Errors: nonNil(slices.Concat(f.Errors, s.Errors))}
		for _, st := range s.Steps() {
			sv.Steps = append(sv.Steps, stepView{Line: st.Line, Role: runner.RoleOf(*st), Text: st.Text})
		}
		fv.Scenarios = append(fv.Scenarios, sv)
	}
	return fv
}

// nonNil keeps empty lists as [] in JSON (not null), so the browser can iterate them.
func nonNil(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}
