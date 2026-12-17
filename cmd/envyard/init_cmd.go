package main

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/scaffold"
)

func initCmd() *cobra.Command {
	var name, from string
	c := &cobra.Command{
		Use:     "init",
		GroupID: groupStart,
		Short:   "Create a workspace here, with the services of services/",
		Long: "Create envyard-workspace.yaml in this folder, with each folder of services/ that has its envyard.yaml. Envyard\n" +
			"does not write the envyard.yaml of a service: it is written by its team, with its contracts in the project. A\n" +
			"service in a git repository is a line of the workspace: { repo: <url>, ref: <branch> }.\n\n" +
			"With --from, a docker-compose.yml is converted: the infrastructure, the variables, the ports and the builds. What it\n" +
			"does not say, as the contracts, is a TODO. No file that exists is changed.",
		Example: `  envyard init
  envyard init --from docker-compose.yml`,
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, args []string) error {
			file, err := filepath.Abs(workspaceFile)
			if err != nil {
				return err
			}
			if _, err := os.Stat(file); err == nil {
				return model.Errorf("%s is already there: a new service is one more line in it", workspaceFile)
			}
			name = cmp.Or(name, scaffold.Name(filepath.Base(filepath.Dir(file))), "workspace")
			if from != "" {
				return initFromCompose(cmd.Context(), file, name, from)
			}
			return initFromServices(cmd.Context(), file, name)
		},
	}
	c.Flags().StringVar(&name, "name", "", "name of the workspace (default: the folder)")
	c.Flags().StringVar(&from, "from", "", "docker-compose.yml to convert")
	return c
}

func createWorkspace(file, text string) error {
	if err := scaffold.WriteNew(file, text); err != nil {
		return err
	}
	fmt.Println("+", rel(file))
	ignoreWorkFiles(filepath.Dir(file))
	return nil
}

func initFromCompose(ctx context.Context, file, name, from string) error {
	c, err := scaffold.FromCompose(from)
	if err != nil {
		return err
	}
	text, err := convert(scaffold.Workspace(name), filepath.Dir(file), filepath.Dir(from), c)
	if err != nil {
		return err
	}
	if err := createWorkspace(file, text); err != nil {
		return err
	}
	if len(c.Notes) > 0 {
		fmt.Println("\nOf the compose file:")
		for _, n := range c.Notes {
			fmt.Println("  -", n)
		}
	}
	return whatIsLeft(ctx)
}

// initFromServices makes a workspace with the folders of services/ that have their manifest. It needs one at least.
func initFromServices(ctx context.Context, file, name string) error {
	root := filepath.Dir(file)
	entries, err := os.ReadDir(filepath.Join(root, "services"))
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	found := map[string]string{} // the folder of each service, by its name
	var without []string
	for _, e := range entries {
		if !e.IsDir() || strings.HasPrefix(e.Name(), ".") {
			continue
		}
		dir := "services/" + e.Name()
		n, ok := load.NameIn(filepath.Join(root, filepath.FromSlash(dir)))
		switch {
		case !ok:
			without = append(without, dir)
		case found[n] != "":
			return model.Errorf("%s and %s have the same name in their envyard.yaml: %s", found[n], dir, n)
		default:
			found[cmp.Or(n, e.Name())] = dir
		}
	}
	if len(found) == 0 {
		msg := "a workspace needs a service at least: put each one in services/<name>, with its envyard.yaml and its contracts"
		if len(without) > 0 {
			msg += "\nThese have no envyard.yaml: " + strings.Join(without, ", ")
		}
		return model.Errorf("%s\nSee: https://github.com/sapphire-labs-dev/envyard/blob/main/docs/reference.md#service-manifest", msg)
	}
	text := scaffold.Workspace(name)
	for _, n := range slices.Sorted(maps.Keys(found)) {
		if text, err = scaffold.AddToCatalog(text, n, scaffold.Entry{Path: found[n]}); err != nil {
			return err
		}
	}
	if err := createWorkspace(file, text); err != nil {
		return err
	}
	fmt.Printf("  %d service(s): %s\n", len(found), strings.Join(slices.Sorted(maps.Keys(found)), ", "))
	if len(without) > 0 {
		fmt.Printf("  left out, without envyard.yaml: %s\n", strings.Join(without, ", "))
	}
	return whatIsLeft(ctx)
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

// whatIsLeft validates the new workspace, and finds what is to be written in the manifests of its services. What is wrong is not an error of the command: it did its part.
func whatIsLeft(ctx context.Context) error {
	lw, err := load.WorkspaceWith(ctx, workspaceFile, loadOpts)
	if err != nil {
		return err
	}
	r := load.Validate(lw)
	for _, name := range lw.Names() {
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
	fmt.Println("\nNext: write a scenario (flows/<name>.flowyard) and run 'envyard check'")
	return nil
}
