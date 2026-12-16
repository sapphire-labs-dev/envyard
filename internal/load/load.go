// Package load reads the workspace and service manifests and validates them.
package load

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"gopkg.in/yaml.v3"

	"github.com/sapphire-labs-dev/envyard/internal/fetch"
	"github.com/sapphire-labs-dev/envyard/internal/gitcache"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// ServiceManifest is the file name expected at the root of each service.
const ServiceManifest = "envyard.yaml"

// Options change where service manifests are read from.
type Options struct {
	// Refs checks out another ref of git services: service -> branch, tag or commit.
	Refs map[string]string
	// Paths reads services from a folder instead (a working copy): service -> path relative to the
	// current directory.
	Paths map[string]string
	// Sources are shared by those who read the same repositories and contracts; nil: nobody else does.
	Sources *Sources
	// NoLinks makes the symbolic links of the repositories plain files: they could lead out of them.
	NoLinks bool
	// Warnings receives what is wrong but does not stop it, e.g. that a repository could not be fetched; nil: stderr.
	Warnings io.Writer
}

// Sources are the git repositories and contracts that were fetched already: each one is fetched once, until Refresh.
type Sources struct {
	repos     gitcache.Cache
	contracts fetch.Cache
}

// Refresh makes the next Workspace see what changed there.
func (s *Sources) Refresh() {
	s.repos.Refresh()
	s.contracts.Refresh()
}

// Workspace reads a workspace file and every service manifest it references.
func Workspace(file string) (*model.LoadedWorkspace, error) {
	return WorkspaceWith(context.Background(), file, Options{})
}

// File reads only the workspace file, without its services: enough for what only needs the cluster.
func File(file string) (*model.LoadedWorkspace, error) {
	abs, err := filepath.Abs(file)
	if err != nil {
		return nil, err
	}
	if st, err := os.Stat(abs); err != nil || st.IsDir() {
		return nil, model.Errorf("workspace file not found: %s (use -w <file> or run from the workspace directory)", abs)
	}
	var ws model.Workspace
	if err := readYAML(abs, &ws, model.KindWorkspace); err != nil {
		return nil, err
	}
	ws.ApplyDefaults()
	if ws.Name == "" {
		return nil, model.Errorf("%s: 'name' is required", abs)
	}

	return &model.LoadedWorkspace{File: abs, Workspace: &ws, Services: map[string]*model.LoadedService{}}, nil
}

// WorkspaceWith reads a workspace, cloning git services into .envyard/repos and applying overrides. The end of ctx also
// stops fetching the contracts, which happens later, when they are needed.
func WorkspaceWith(ctx context.Context, file string, opt Options) (*model.LoadedWorkspace, error) {
	if opt.Sources == nil {
		opt.Sources = &Sources{}
	}
	if opt.Warnings == nil {
		opt.Warnings = os.Stderr
	}
	lw, err := File(file)
	if err != nil {
		return nil, err
	}
	ws := lw.Workspace
	for _, k := range append(model.SortedKeys(opt.Refs), model.SortedKeys(opt.Paths)...) {
		if _, ok := ws.Services[k]; !ok {
			return nil, model.Errorf("'%s' is not in the workspace catalog (known: %s)", k, strings.Join(model.SortedKeys(ws.Services), ", "))
		}
	}
	var get func(id string) (string, error)
	if ws.Contracts.Fetch != "" {
		get = func(id string) (string, error) {
			return opt.Sources.contracts.Get(ctx, opt.Warnings, lw.Root(), ws.Contracts, id)
		}
	}
	lw.Fetch = get
	for _, name := range model.SortedKeys(ws.Services) {
		ref := ws.Services[name]
		dir, repo, source, fromPath, err := serviceDir(ctx, lw, name, ref, opt)
		if err != nil {
			return nil, err
		}
		f := filepath.Join(dir, ServiceManifest)
		var m model.Service
		if err := readYAML(f, &m, model.KindService, model.KindExternal); err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil, model.Errorf("services.%s: %s not found", name, f)
			}
			return nil, err
		}
		m.ApplyDefaults()
		if m.Name != "" && m.Name != name {
			return nil, model.Errorf("%s: name '%s' does not match catalog key '%s'", f, m.Name, name)
		}
		lw.Services[name] = &model.LoadedService{Name: name, Dir: dir, Manifest: &m, Source: source, FromPath: fromPath, Repo: repo, Fetch: get}
	}
	return lw, nil
}

// serviceDir finds the folder of a service: an override path, a git checkout, or a workspace path.
func serviceDir(ctx context.Context, lw *model.LoadedWorkspace, name string, ref model.ServiceRef, opt Options) (dir, repo, source string, fromPath bool, err error) {
	if p, ok := opt.Paths[name]; ok {
		abs, err := filepath.Abs(p)
		if err != nil {
			return "", "", "", false, err
		}
		if st, err := os.Stat(abs); err != nil || !st.IsDir() {
			return "", "", "", false, model.Errorf("--local %s=%s: folder not found", name, p)
		}
		return abs, "", "local " + p, false, nil
	}
	switch {
	case ref.Path != "" && ref.Repo != "":
		return "", "", "", false, model.Errorf("services.%s: use either 'path' or 'repo', not both", name)
	case ref.Path != "":
		if r, ok := opt.Refs[name]; ok {
			return "", "", "", false, model.Errorf("--ref %s=%s: '%s' is a folder of the workspace, not a git repo", name, r, name)
		}
		return filepath.Join(lw.Root(), ref.Path), "", ref.Path, true, nil
	case ref.Repo != "":
		want := ref.Ref
		if r, ok := opt.Refs[name]; ok {
			want = r
		}
		repos, err := model.WorkDir(lw.Root(), "repos")
		if err != nil {
			return "", "", "", false, err
		}
		co, err := opt.Sources.repos.Get(ctx, opt.Warnings, gitcache.Dir(repos, name, want), ref.Repo, want, opt.NoLinks)
		if err != nil {
			return "", "", "", false, model.Errorf("services.%s: %v", name, err)
		}
		label := want
		if label == "" {
			label = "default branch"
		}
		return filepath.Join(co.Dir, filepath.FromSlash(ref.Dir)), co.Dir, fmt.Sprintf("git %s @ %s (%s)", ref.Repo, label, co.Commit), false, nil
	}
	return "", "", "", false, model.Errorf("services.%s: 'path' or 'repo' is required", name)
}

// NameIn is the name in the manifest of a folder; ok is false when it has no manifest.
func NameIn(dir string) (name string, ok bool) {
	var m struct {
		Name string `yaml:"name"`
	}
	data, err := os.ReadFile(filepath.Join(dir, ServiceManifest))
	if err != nil {
		return "", false
	}
	_ = yaml.Unmarshal(data, &m) // who loads it says what is wrong
	return m.Name, true
}

func readYAML(file string, out any, kinds ...string) error {
	data, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	if err := checkFormat(file, data, kinds); err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true) // a typo would be ignored, and the service would run without what it asks for
	if err := dec.Decode(out); err != nil && !errors.Is(err, io.EOF) {
		return model.Errorf("cannot parse %s: %s", file, unknownField.ReplaceAllString(err.Error(), "unknown field '$1'"))
	}
	return nil
}

// checkFormat refuses the files of another version of Envyard, or of another kind. Both may be left out.
func checkFormat(file string, data []byte, kinds []string) error {
	var head struct {
		APIVersion string `yaml:"apiVersion"`
		Kind       string `yaml:"kind"`
	}
	if yaml.Unmarshal(data, &head) != nil {
		return nil // who reads the rest says what is wrong
	}
	if v := head.APIVersion; v != "" && v != model.APIVersion {
		return model.Errorf("%s: apiVersion '%s' is not supported: this envyard reads %s", file, v, model.APIVersion)
	}
	if k := head.Kind; k != "" && !slices.Contains(kinds, k) {
		return model.Errorf("%s: kind is '%s', but a %s is expected here", file, k, strings.Join(kinds, " or "))
	}
	return nil
}

var unknownField = regexp.MustCompile(`field (\S+) not found in type \S+`)
