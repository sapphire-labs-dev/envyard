package main

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/gitcache"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/scaffold"
)

func initCmd() *cobra.Command {
	var name, from string
	c := &cobra.Command{
		Use:     "init",
		GroupID: groupStart,
		Args:    cobra.NoArgs,
		Short:   "Create a workspace here, empty or from a docker-compose.yml",
		Long: "Create envyard-workspace.yaml in this folder. With --from, a docker-compose.yml is converted: a manifest for each\n" +
			"of its services, its databases and brokers as infrastructure, and a list of what was not converted.\n" +
			"No file that exists is changed.",
		Example: `  envyard init
  envyard init --from docker-compose.yml`,
		RunE: func(cmd *cobra.Command, _ []string) error {
			file, err := filepath.Abs(workspaceFile)
			if err != nil {
				return err
			}
			if _, err := os.Stat(file); err == nil {
				return model.Errorf("%s is already there; 'envyard add service' adds services to it", workspaceFile)
			}
			name = cmp.Or(name, scaffold.Name(filepath.Base(filepath.Dir(file))), "workspace")
			text := scaffold.Workspace(name)
			var converted *scaffold.Converted
			if from != "" {
				if converted, err = scaffold.FromCompose(from); err != nil {
					return err
				}
				if text, err = convert(text, filepath.Dir(file), filepath.Dir(from), converted); err != nil {
					return err
				}
			}
			if err := scaffold.WriteNew(file, text); err != nil {
				return err
			}
			fmt.Println("+", rel(file))
			ignoreWorkFiles(filepath.Dir(file))
			if converted == nil {
				fmt.Println("\nNext: envyard add service <folder or git repository of a service>")
				return nil
			}
			if len(converted.Notes) > 0 {
				fmt.Println("\nOf the compose file:")
				for _, n := range converted.Notes {
					fmt.Println("  -", n)
				}
			}
			return whatIsLeft(cmd.Context(), "")
		},
	}
	c.Flags().StringVar(&name, "name", "", "name of the workspace (default: the folder)")
	c.Flags().StringVar(&from, "from", "", "docker-compose.yml to convert")
	return c
}

// convert writes the manifests of a compose file, and gives the text of the workspace with them.
func convert(text, root, from string, c *scaffold.Converted) (string, error) {
	for _, s := range c.Services {
		dir, err := filepath.Abs(filepath.Join(from, filepath.FromSlash(s.Dir)))
		if err != nil {
			return "", err
		}
		if s.Entry.Path, err = slashRel(root, dir); err != nil {
			return "", err
		}
		if text, err = scaffold.AddToCatalog(text, s.Manifest.Name, s.Entry); err != nil {
			return "", err
		}
		if err := writeManifest(dir, &s.Report); err != nil {
			return "", err
		}
	}
	if len(c.Images) > 0 {
		text += "\ninfra:  # the versions of the compose file; without them, Envyard chooses\n"
		for _, kind := range slices.Sorted(maps.Keys(c.Images)) {
			text += fmt.Sprintf("  %s: { image: %q }\n", kind, c.Images[kind])
		}
	}
	return text, nil
}

// writeManifest writes the manifest of a service, if it has none, and says what is missing in it.
func writeManifest(dir string, r *scaffold.Report) error {
	file := filepath.Join(dir, load.ServiceManifest)
	if _, err := os.Stat(file); err == nil {
		fmt.Printf("= %s (it was there, and stays as it is)\n", rel(file))
		return nil
	}
	if err := scaffold.WriteNew(file, r.Manifest.Text()); err != nil {
		return err
	}
	fmt.Println("+", rel(file))
	for _, n := range r.Notes {
		fmt.Println("    -", n)
	}
	return nil
}

// slashRel is a folder as the workspace writes it.
func slashRel(root, dir string) (string, error) {
	out, err := filepath.Rel(root, dir)
	if err != nil { // another drive
		return filepath.ToSlash(dir), model.Errorf("%s and the workspace are in different disks: put the workspace in the same one", dir)
	}
	return filepath.ToSlash(out), nil
}

// ignoreWorkFiles keeps what Envyard writes out of git, when the folder is of a repository and it is not yet.
func ignoreWorkFiles(dir string) {
	file := filepath.Join(dir, ".gitignore")
	old, err := os.ReadFile(file)
	if err != nil && !os.IsNotExist(err) || strings.Contains(string(old), ".envyard") {
		return
	}
	if len(old) > 0 && !strings.HasSuffix(string(old), "\n") {
		old = append(old, '\n')
	}
	if os.WriteFile(file, append(old, ".envyard/\n"...), 0o644) == nil {
		fmt.Println("+ .envyard/ in", rel(file))
	}
}

// whatIsLeft validates the workspace after it was changed, and finds what is to be written in the manifest of the service
// that was added, or in all of them. What is wrong is not an error of the command: it did its part.
func whatIsLeft(ctx context.Context, added string) error {
	lw, err := load.WorkspaceWith(ctx, workspaceFile, loadOpts)
	if err != nil {
		return err
	}
	r := load.Validate(lw)
	for _, name := range lw.Names() {
		if added != "" && name != added {
			continue
		}
		file := filepath.Join(lw.Services[name].Dir, load.ServiceManifest)
		data, _ := os.ReadFile(file)
		if n := strings.Count(string(data), scaffold.Todo); n > 0 {
			r.Warnings = append(r.Warnings, fmt.Sprintf("%s: %d %s in %s", name, n, scaffold.Todo, rel(file)))
		}
	}
	if len(r.Errors)+len(r.Warnings) > 0 {
		fmt.Println("\nStill to do:")
		for _, e := range append(r.Errors, r.Warnings...) {
			fmt.Println("  -", e)
		}
	}
	fmt.Println("\nNext: read the manifests, write a scenario (flows/<name>.flowyard) and run 'envyard check'")
	return nil
}

func addCmd() *cobra.Command {
	c := &cobra.Command{Use: "add", GroupID: groupStart, Short: "Add a service to the workspace"}
	c.AddCommand(addServiceCmd())
	return c
}

// addFlags are what somebody knows better than what is found.
type addFlags struct {
	name, image, external, repository, health string
	gitRef, dir                               string
	port                                      int
	worker                                    bool
}

func addServiceCmd() *cobra.Command {
	var f addFlags
	c := &cobra.Command{
		Use:   "service [folder | git repository]",
		Args:  cobra.MaximumNArgs(1),
		Short: "Write the envyard.yaml of a service from its files, and put it in the workspace",
		Long: "Write the envyard.yaml of a service and add it to the workspace.\n\n" +
			"In a folder with Spring Boot, the port, the health check, the databases, the topics, the contracts and the services\n" +
			"that it calls come from its files; of others, the build and the port, from the Dockerfile. Every value says where\n" +
			"it was, and what was not found is a TODO. An envyard.yaml that is already there is not changed.",
		Example: `  envyard add service ../orders
  envyard add service https://github.com/acme/payments.git --git-ref main
  envyard add service --image ghcr.io/acme/inventory:1.4.2 --port 8080
  envyard add service --external supplier-api.yaml --name supplier     # never runs: it is a mock`,
		RunE: func(cmd *cobra.Command, args []string) error {
			from := []string{f.image, f.external}
			if len(args) > 0 {
				from = append(from, args[0])
			}
			if len(slices.DeleteFunc(from, func(s string) bool { return s == "" })) != 1 {
				return model.Errorf("say one of: the folder of the service, its git repository, --image or --external")
			}
			lw, err := load.File(workspaceFile)
			if err != nil {
				return model.Errorf("%v\n'envyard init' creates one", err)
			}
			switch {
			case f.image != "":
				return f.fromImage(cmd.Context(), lw)
			case f.external != "":
				return f.fromContract(cmd.Context(), lw)
			case isRepository(args[0]):
				return f.fromGit(cmd.Context(), lw, args[0])
			}
			return f.fromFolder(cmd.Context(), lw, args[0])
		},
	}
	c.Flags().StringVar(&f.name, "name", "", "name of the service (default: the one that its files say, or the folder)")
	c.Flags().StringVar(&f.image, "image", "", "a published image, for a service without its sources")
	c.Flags().StringVar(&f.external, "external", "", "the OpenAPI of a service of somebody else, which is only a mock")
	c.Flags().StringVar(&f.repository, "repository", "", "where its image is published (ghcr.io/acme/orders)")
	c.Flags().IntVar(&f.port, "port", 0, "its HTTP port")
	c.Flags().StringVar(&f.health, "health", "", "path of its health check")
	c.Flags().BoolVar(&f.worker, "worker", false, "it has no HTTP port")
	c.Flags().StringVar(&f.gitRef, "git-ref", "", "branch, tag or commit, for a git repository")
	c.Flags().StringVar(&f.dir, "dir", "", "its folder inside the git repository")
	return c
}

var repository = regexp.MustCompile(`^(https?|ssh|git|file)://|^[\w.-]+@[\w.-]+:|\.git$`)

// isRepository tells the address of a git repository from a folder.
func isRepository(s string) bool {
	st, err := os.Stat(s)
	return repository.MatchString(s) && (err != nil || !st.IsDir())
}

// apply puts what the flags say over what was found.
func (f *addFlags) apply(m *scaffold.Manifest) {
	m.Name = cmp.Or(f.name, m.Name)
	if f.repository != "" {
		m.Repository = scaffold.Found{Value: f.repository}
	}
	if f.port != 0 {
		m.Port, m.Worker = scaffold.Found{Value: strconv.Itoa(f.port)}, scaffold.Found{}
	}
	if f.health != "" {
		m.Health = scaffold.Found{Value: f.health}
	}
	if f.worker {
		none := scaffold.Found{}
		m.Worker, m.Port, m.Health, m.HealthPort, m.OpenAPI = scaffold.Found{Value: "true"}, none, none, none, none
	}
}

func (f *addFlags) fromFolder(ctx context.Context, lw *model.LoadedWorkspace, folder string) error {
	dir, err := filepath.Abs(folder)
	if err != nil {
		return err
	}
	if st, err := os.Stat(dir); err != nil || !st.IsDir() {
		return model.Errorf("folder not found: %s", folder)
	}
	r := scaffold.Detect(dir, model.SortedKeys(lw.Workspace.Services))
	if err := f.named(r, dir); err != nil {
		return err
	}
	path, err := slashRel(lw.Root(), dir)
	if err != nil {
		return err
	}
	return add(ctx, lw, r, dir, scaffold.Entry{Path: path})
}

// named applies the flags. The name of a manifest that is already there wins: the workspace has to say the same.
func (f *addFlags) named(r *scaffold.Report, dir string) error {
	f.apply(r.Manifest)
	if name, ok := load.NameIn(dir); ok && name != "" {
		if f.name != "" && f.name != name {
			return model.Errorf("the envyard.yaml of this service says that its name is '%s'", name)
		}
		r.Manifest.Name = name
	}
	return nil
}

// fromGit adds the repository, if it has a manifest. One without it cannot get it from here: the manifest goes next to
// the workspace, and the service runs its published image.
func (f *addFlags) fromGit(ctx context.Context, lw *model.LoadedWorkspace, url string) error {
	repos, err := model.WorkDir(lw.Root(), "repos")
	if err != nil {
		return err
	}
	guess := cmp.Or(f.name, scaffold.Name(strings.TrimSuffix(filepath.Base(filepath.FromSlash(url)), ".git")))
	co, err := new(gitcache.Cache).Get(ctx, os.Stderr, gitcache.Dir(repos, guess, f.gitRef), url, f.gitRef, false)
	if err != nil {
		return err
	}
	dir := filepath.Join(co.Dir, filepath.FromSlash(f.dir))
	r := scaffold.Detect(dir, model.SortedKeys(lw.Workspace.Services))
	if f.name == "" && r.Manifest.Name == scaffold.Name(filepath.Base(dir)) {
		r.Manifest.Name = guess // the folder of the clone says nothing
	}
	if _, ok := load.NameIn(dir); ok {
		if err := f.named(r, dir); err != nil {
			return err
		}
		return add(ctx, lw, r, dir, scaffold.Entry{Repo: url, Ref: f.gitRef, Dir: f.dir})
	}
	f.apply(r.Manifest)
	m := r.Manifest
	m.Build, m.Dockerfile, m.Context = scaffold.Found{}, "", ""
	to := filepath.Join(lw.Root(), "services", m.Name)
	for _, c := range m.ContractFiles() {
		if err := copyNew(filepath.Join(dir, filepath.FromSlash(c)), filepath.Join(to, filepath.FromSlash(c))); err != nil {
			return err
		}
	}
	r.Notes = append(r.Notes, "its repository has no envyard.yaml, so this one, with copies of its contracts, is in the workspace and runs the published image (image.repository). "+
		"To build it and to read the contracts of each branch, put this file in the repository and write 'repo: "+url+"' in the workspace")
	return add(ctx, lw, r, to, scaffold.Entry{Path: "services/" + m.Name})
}

func (f *addFlags) fromImage(ctx context.Context, lw *model.LoadedWorkspace) error {
	host, path, tag := execx.SplitImage(f.image)
	repo := host + "/" + path
	if host == "docker.io" {
		repo = strings.TrimPrefix(path, "library/")
	}
	m := &scaffold.Manifest{Name: scaffold.Name(path[strings.LastIndex(path, "/")+1:]), Repository: scaffold.Found{Value: repo},
		Port: scaffold.Found{Value: "8080", Where: scaffold.Todo + ": its HTTP port (worker: true, in place of it, if it has none)"}}
	if ports := (execx.Docker{}).Ports(ctx, f.image); len(ports) > 0 {
		m.Port = scaffold.Found{Value: strconv.Itoa(ports[0]), Where: "EXPOSE of the image"}
	}
	f.apply(m)
	r := &scaffold.Report{Manifest: m, Notes: []string{"write in requires what it needs, and its OpenAPI in provides.http.openapi"}}
	e := scaffold.Entry{Path: "services/" + m.Name}
	if tag != "latest" {
		e.Version = tag
	}
	return add(ctx, lw, r, filepath.Join(lw.Root(), "services", m.Name), e)
}

func (f *addFlags) fromContract(ctx context.Context, lw *model.LoadedWorkspace) error {
	if f.name == "" {
		return model.Errorf("say the name of the service with --name")
	}
	to := filepath.Join(lw.Root(), "services", f.name)
	contract := "api/openapi" + filepath.Ext(f.external)
	if err := copyNew(f.external, filepath.Join(to, filepath.FromSlash(contract))); err != nil {
		return err
	}
	m := &scaffold.Manifest{Kind: model.KindExternal, Name: f.name, OpenAPI: scaffold.Found{Value: contract},
		Port: scaffold.Found{Value: strconv.Itoa(cmp.Or(f.port, 8080))}}
	return add(ctx, lw, &scaffold.Report{Manifest: m}, to, scaffold.Entry{Path: "services/" + f.name})
}

func copyNew(from, to string) error {
	data, err := os.ReadFile(from)
	if err != nil {
		return err
	}
	if err := scaffold.WriteNew(to, string(data)); err != nil {
		return err
	}
	fmt.Println("+", rel(to))
	return nil
}

// add writes the manifest and the line of the workspace.
func add(ctx context.Context, lw *model.LoadedWorkspace, r *scaffold.Report, dir string, e scaffold.Entry) error {
	name := r.Manifest.Name
	if err := load.CheckName(name); err != nil {
		return model.Errorf("%v; choose one with --name", err)
	}
	data, err := os.ReadFile(lw.File)
	if err != nil {
		return err
	}
	text, err := scaffold.AddToCatalog(string(data), name, e)
	if err != nil {
		return err
	}
	if err := writeManifest(dir, r); err != nil {
		return err
	}
	if err := os.WriteFile(lw.File, []byte(text), 0o644); err != nil {
		return err
	}
	fmt.Printf("+ %s in %s\n", name, rel(lw.File))
	return whatIsLeft(ctx, name)
}
