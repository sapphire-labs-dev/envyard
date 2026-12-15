package main

import (
	"context"
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/embedded"
	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// doctor checks everything Envyard depends on and says how to fix what is missing.
func doctorCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "doctor",
		GroupID: groupStart,
		Short:   "Check your setup: tools, Docker, the workspace, the registry and the cluster",
		Long: "Check everything Envyard needs and explain how to fix what is missing:\n" +
			"  - required tools (docker, kind, kubectl) and a running Docker daemon\n" +
			"  - optional tools (mvn, git), needed only by some features\n" +
			"  - the workspace file and its scenarios\n" +
			"  - the local registry and the kind cluster",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()
			d := &checklist{}
			d.tools(ctx)
			if lw := d.workspace(ctx); lw != nil && len(engine.CheckTools(ctx)) == 0 {
				d.environment(ctx, lw)
			}
			fmt.Println()
			if d.failed > 0 {
				fmt.Printf("%d problem(s) to fix.\n", d.failed)
				return errSilent
			}
			fmt.Println("All good. Next: 'envyard check', then 'envyard test' (or 'envyard ui').")
			return nil
		},
	}
}

func (d *checklist) tools(ctx context.Context) {
	d.section("Required tools")
	for _, t := range []string{"docker", "kind", "kubectl"} {
		if p, ok := execx.Which(t); ok {
			d.ok(t, p)
		} else {
			d.fail(t, "not found: "+engine.InstallHint(t))
		}
	}
	if _, ok := execx.Which("docker"); ok {
		if v, ok := execx.FindDaemon(ctx); ok {
			d.ok("docker daemon", fmt.Sprintf("%s %s is running (%s); kind uses %s", v.Product, v.Version, v.Arch, execx.KindProvider(ctx)))
		} else {
			d.fail("docker daemon", "not running: start Docker Desktop (or the docker service)")
		}
	}
	if !embedded.Has() { // a released envyard has the program that Go would build
		if p, ok := execx.Which("go"); ok {
			d.ok("go", p)
		} else {
			d.fail("go", "not found: this envyard was built from the sources, and it builds there the program that runs in the cluster")
		}
	}

	d.section("Optional tools")
	for _, t := range [][2]string{
		{"mvn", "builds services with image.build.type: jib"},
		{"git", "reads services from git repositories (repo: in the workspace)"},
	} {
		if p, ok := execx.Which(t[0]); ok {
			d.ok(t[0], p)
		} else {
			d.warn(t[0], "not found; "+t[1])
		}
	}
}

// workspace returns nil when there is none to go on with.
func (d *checklist) workspace(ctx context.Context) *model.LoadedWorkspace {
	d.section("Workspace")
	lw, err := load.WorkspaceWith(ctx, workspaceFile, loadOpts)
	if err != nil {
		d.fail(workspaceFile, err.Error())
		return nil
	}
	if r := load.Validate(lw); !r.OK() {
		d.fail(lw.Workspace.Name, fmt.Sprintf("%d error(s): run 'envyard validate'", len(r.Errors)))
		return lw
	}
	d.ok(lw.Workspace.Name, fmt.Sprintf("%d service(s) in %s", len(lw.Services), workspaceFile))
	cat, err := flowyard.Load(lw, []string{lw.Root()}, rel)
	if err != nil {
		return lw
	}
	errs := 0
	for _, diag := range cat.Diagnostics {
		if !diag.Warning {
			errs++
		}
	}
	if errs == 0 {
		d.ok("scenarios", fmt.Sprintf("%d flow(s) in %d file(s), all match their contracts", len(cat.Flows), len(cat.Files)))
	} else {
		d.fail("scenarios", fmt.Sprintf("%d error(s): run 'envyard check'", errs))
	}
	return lw
}

func (d *checklist) environment(ctx context.Context, lw *model.LoadedWorkspace) {
	d.section("Environment")
	if lw.Workspace.Registry.Local {
		if (execx.Docker{}).RegistryRunning(ctx) {
			d.ok("registry", execx.RegistryName+" on "+(execx.Docker{}).RegistryHost(ctx))
		} else {
			d.info("registry", "not running yet; it starts with 'envyard up' or 'test'")
		}
	}
	cl := execx.ClusterOf(lw.Workspace.Cluster, nil)
	exists, err := cl.Exists(ctx)
	switch {
	case err != nil:
		d.fail("cluster", err.Error())
	case !exists:
		d.info("cluster", "kind-"+cl.Name+" does not exist yet; 'envyard up' or 'test' creates it")
	default:
		what := "no flow deployed"
		if flow, _ := cl.Active(ctx); flow != "" {
			what = "flow '" + flow + "' deployed"
		}
		d.ok("cluster", "kind-"+cl.Name+", "+what)
	}
}

// checklist prints aligned check results.
type checklist struct{ failed int }

func (d *checklist) section(title string) { fmt.Printf("\n%s\n", title) }
func (d *checklist) line(mark, name, detail string) {
	fmt.Printf("  %s %-16s %s\n", mark, name, strings.TrimSpace(detail))
}
func (d *checklist) ok(name, detail string)   { d.line("[ok]", name, detail) }
func (d *checklist) info(name, detail string) { d.line("[--]", name, detail) }
func (d *checklist) warn(name, detail string) { d.line("[!] ", name, detail) }
func (d *checklist) fail(name, detail string) { d.failed++; d.line("[x] ", name, detail) }
