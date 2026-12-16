package main

import (
	"cmp"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/infra"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/render"
)

// planFlags are the slicing options shared by plan / render / up.
type planFlags struct {
	flow  string
	local []string
	with  []string
	mock  []string
	tag   []string

	asked    []string // --local as it was written
	together bool     // every flow, in one environment
}

const togetherHelp = "run every flow in one environment, with all that they need: one deploy instead of one per flow, but more services at once"

// noWait is --no-wait.
var noWait bool

const flowArgs = "[.flowyard files or directories...]"

const localHelp = "build these services here instead of using published images: 'orders', 'all', or " +
	"'orders=../orders' to use a working copy (repeatable)"

const tagHelp = "image tag of published services: 'pr-42' for all, 'payments=pr-42' for one (repeatable; default: the service's version in the workspace, then defaults.imageTag)"

// options turns the flags into plan options; --tag accepts a default tag and svc=tag overrides.
func (f *planFlags) options() plan.Options {
	tags := f.tags()
	o := plan.Options{Local: f.local, With: f.with, Mock: f.mock, Tags: tags, ImageTag: tags[""]}
	delete(tags, "")
	return o
}

// tags are those of --tag, by service; "" is for all of them.
func (f *planFlags) tags() map[string]string {
	out := map[string]string{}
	for _, t := range f.tag {
		svc, tag, ok := strings.Cut(t, "=")
		if !ok {
			svc, tag = "", t
		}
		out[strings.TrimSpace(svc)] = strings.TrimSpace(tag)
	}
	return out
}

// useWorkingCopies turns '--local svc=path' into a path override (read the service from that folder,
// e.g. your working copy) and leaves only service names in f.local.
func (f *planFlags) useWorkingCopies() {
	f.asked = f.local
	loadOpts.Paths = map[string]string{}
	var names []string
	for _, l := range f.local {
		if svc, path, ok := strings.Cut(l, "="); ok {
			svc = strings.TrimSpace(svc)
			loadOpts.Paths[svc] = strings.TrimSpace(path)
			names = append(names, svc)
		} else {
			names = append(names, l)
		}
	}
	f.local = names
}

func (f *planFlags) register(c *cobra.Command) {
	c.Flags().StringVarP(&f.flow, "flow", "f", "", "the @flow('name') of the .flowyard scenarios to run")
	c.Flags().StringSliceVar(&f.local, "local", nil, localHelp)
	c.Flags().StringSliceVar(&f.with, "with", nil, "also run these services for real")
	c.Flags().StringSliceVar(&f.mock, "mock", nil, "force these services to be mocked")
	c.Flags().StringSliceVar(&f.tag, "tag", nil, tagHelp)
	c.Flags().BoolVar(&f.together, "together", false, togetherHelp)
	c.MarkFlagsMutuallyExclusive("flow", "together")
	c.MarkFlagsOneRequired("flow", "together")
}

// makePlan loads the workspace, finds the @flow in the .flowyard files (args, default: workspace dir) and slices.
func (f *planFlags) makePlan(ctx context.Context, args []string) (*model.LoadedWorkspace, *plan.Plan, error) {
	f.useWorkingCopies()
	lw, err := loadWorkspace(ctx)
	if err != nil {
		return nil, nil, err
	}
	if len(args) == 0 {
		args = []string{lw.Root()}
	}
	var names []string
	if !f.together {
		names = []string{f.flow}
	}
	cat, err := flowyard.Load(lw, args, rel, names...)
	if err != nil {
		return nil, nil, err
	}
	if f.together {
		names = cat.Names()
	}
	var flows []*flowyard.Flow
	for _, name := range names {
		fl, err := cat.Get(name)
		if err != nil {
			return nil, nil, err
		}
		if n := len(cat.Broken(name)); n > 0 {
			fmt.Fprintf(os.Stderr, "warning: %d scenario(s) of '%s' have errors and are left out (run 'envyard check')\n", n, name)
		}
		flows = append(flows, fl)
	}
	if len(flows) == 0 {
		return nil, nil, model.Errorf("no %s files found in %s", flowyard.Extension, strings.Join(args, ", "))
	}
	p, err := engine.PlanTogether(lw, flows, f.options())
	if err != nil {
		return nil, nil, err
	}
	return lw, p, nil
}

func validateCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "validate",
		GroupID: groupInspect,
		Short:   "Validate the workspace and every service manifest",
		RunE: func(cmd *cobra.Command, _ []string) error {
			lw, err := load.WorkspaceWith(cmd.Context(), workspaceFile, loadOpts)
			if err != nil {
				return err
			}
			r := load.Validate(lw)
			for _, w := range r.Warnings {
				fmt.Println("  !", w)
			}
			for _, e := range r.Errors {
				fmt.Println("  x", e)
			}
			if !r.OK() {
				fmt.Printf("x %d error(s)\n", len(r.Errors))
				return errSilent
			}
			fmt.Printf("OK workspace '%s': %d services\n", lw.Workspace.Name, len(lw.Services))
			return nil
		},
	}
}

func planCmd() *cobra.Command {
	var f planFlags
	c := &cobra.Command{
		Use:     "plan (--flow <name> | --together) " + flowArgs,
		GroupID: groupInspect,
		Example: `  envyard plan --flow checkout
  envyard plan --flow orders --with payments`,
		Short: "Show what a flow needs: real services, mocks and infra (derived from its scenarios)",
		RunE: func(cmd *cobra.Command, args []string) error {
			lw, p, err := f.makePlan(cmd.Context(), args)
			if err != nil {
				return err
			}
			printPlan(lw, p)
			return nil
		},
	}
	f.register(c)
	return c
}

// printSources says where manifests and contracts came from, for services not read from a workspace folder.
func printSources(lw *model.LoadedWorkspace, names []string) {
	header := false
	for _, n := range names {
		s := lw.Services[n]
		if s == nil || s.FromPath {
			continue
		}
		if !header {
			fmt.Println("\n  Sources (manifest, contracts and local builds):")
			header = true
		}
		fmt.Printf("    %-14s %s\n", n, s.Source)
	}
}

func printPlan(lw *model.LoadedWorkspace, p *plan.Plan) {
	fmt.Printf("Flow '%s'  (workspace %s, cluster kind-%s)\n", p.Flow, lw.Workspace.Name, lw.Workspace.Cluster.Name)
	fmt.Printf("  from %s\n\n", p.Origin)
	fmt.Printf("  %-16s %-24s %s\n", "SERVICE", "MODE", "DETAIL")
	for _, s := range p.Services {
		detail := s.Image
		if s.Mode.IsMock() {
			detail = "called by " + strings.Join(s.CalledBy, ", ")
		}
		entry := ""
		if s.Name == p.Entrypoint {
			entry = "  <- entrypoint"
		}
		fmt.Printf("  %-16s %-24s %s%s\n", s.Name, s.Mode, detail, entry)
	}
	if len(p.Infra) > 0 {
		fmt.Println("\n  Infra:")
		for _, cap := range model.SortedKeys(p.Infra) {
			dbs := ""
			if len(p.Infra[cap]) > 0 {
				dbs = "  (" + infra.ContentName(cap) + ": " + strings.Join(p.Infra[cap], ", ") + ")"
			}
			fmt.Printf("    - %s%s\n", cap, dbs)
		}
	}
	if len(p.Skipped) > 0 {
		fmt.Println("\n  Not deployed (not needed):", strings.Join(p.Skipped, ", "))
	}
	var names []string
	for _, s := range p.Services {
		names = append(names, s.Name)
	}
	printSources(lw, names)
	for _, w := range p.Warnings {
		fmt.Println("\n  warning:", w)
	}
	fmt.Println()
}

func renderCmd() *cobra.Command {
	var f planFlags
	var output string
	c := &cobra.Command{
		Use:     "render (--flow <name> | --together) " + flowArgs,
		GroupID: groupInspect,
		Short:   "Write the Kubernetes manifests for a flow (no cluster needed)",
		RunE: func(cmd *cobra.Command, args []string) error {
			lw, p, err := f.makePlan(cmd.Context(), args)
			if err != nil {
				return err
			}
			objs, err := render.Render(lw, p, render.Options{})
			if err != nil {
				return err
			}
			y, err := k8s.ToYAML(objs)
			if err != nil {
				return err
			}
			if output == "" {
				fmt.Print(y)
				return nil
			}
			if err := os.MkdirAll(output, 0o755); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(output, "resources.yaml"), []byte(y), 0o644); err != nil {
				return err
			}
			if err := os.WriteFile(filepath.Join(output, "kind-config.yaml"),
				[]byte(render.KindConfig(cmp.Or(lw.Workspace.Cluster.HostPort, model.DefaultHostPort), lw.Workspace.Registry.Local)), 0o644); err != nil {
				return err
			}
			fmt.Println("wrote", filepath.Join(output, "resources.yaml"), "and kind-config.yaml")
			return nil
		},
	}
	f.register(c)
	c.Flags().StringVarP(&output, "output", "o", "", "output directory (default: stdout)")
	return c
}

func upCmd() *cobra.Command {
	var f planFlags
	var opt engine.DeployOptions
	c := &cobra.Command{
		Use:     "up (--flow <name> | --together) " + flowArgs,
		GroupID: groupRun,
		Example: `  envyard up --flow checkout --local orders
  envyard up --flow checkout --local orders=../orders   # your working copy`,
		Short: "Create/reuse the kind cluster, build local services, deploy the flow and wait",
		RunE: func(cmd *cobra.Command, args []string) error {
			if err := requireTools(cmd.Context()); err != nil {
				return err
			}
			lw, p, err := f.makePlan(cmd.Context(), args)
			if err != nil {
				return err
			}
			printPlan(lw, p)
			resources, err := newEngine().Up(cmd.Context(), lw, p, opt)
			if err != nil {
				return err
			}

			fmt.Printf("\nOK flow '%s' is up\n", p.Flow)
			if p.Entrypoint != "" {
				fmt.Printf("  entrypoint %s -> http://localhost:%d\n", p.Entrypoint,
					execx.ClusterOf(lw.Workspace.Cluster, nil).HostPort(cmd.Context(), render.EntrypointNodePort))
			}
			fmt.Println("  other services: envyard kubectl port-forward svc/<name> <localPort>:<port>")
			fmt.Println("  manifests:", resources)
			return nil
		},
	}
	f.register(c)
	deployFlags(c, &opt)
	return c
}

// deployFlags are the flags of the commands that deploy.
func deployFlags(c *cobra.Command, opt *engine.DeployOptions) {
	c.Flags().DurationVar(&opt.Timeout, "timeout", engine.DefaultTimeout, "rollout timeout per deployment")
	c.Flags().BoolVar(&opt.SkipBuild, "skip-build", false, "do not rebuild --local images (reuse what is in Docker)")
	c.Flags().BoolVar(&opt.Rebuild, "rebuild", false, "build --local images even if their code did not change")
	c.MarkFlagsMutuallyExclusive("skip-build", "rebuild")
	c.Flags().BoolVar(&noWait, "no-wait", false, "fail if another envyard is using the cluster, instead of waiting for it to finish")
}

func statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "status",
		GroupID: groupRun,
		Short:   "Show the deployments, pods and services of the active flow",
		RunE: func(cmd *cobra.Command, _ []string) error {
			lw, err := load.File(workspaceFile)
			if err != nil {
				return err
			}
			ctx := cmd.Context()
			cl := execx.ClusterOf(lw.Workspace.Cluster, os.Stdout)
			exists, err := cl.Exists(ctx)
			if err != nil {
				return err
			}
			if !exists {
				fmt.Printf("cluster '%s' does not exist (run 'envyard up')\n", cl.Name)
				return errSilent
			}
			flow, _ := cl.Active(ctx)
			if flow == "" {
				flow = "(none)"
			}
			fmt.Println("active flow:", flow)
			fmt.Printf("entrypoint:  http://localhost:%d\n", cl.HostPort(ctx, render.EntrypointNodePort))
			if lw.Workspace.Registry.Local {
				fmt.Println("registry:   ", (execx.Docker{}).RegistryHost(ctx))
			}
			return cl.Status(ctx)
		},
	}
}

func downCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "down",
		GroupID: groupRun,
		Short:   "Delete the kind cluster (and everything in it)",
		RunE: func(cmd *cobra.Command, _ []string) error {
			lw, err := load.File(workspaceFile)
			if err != nil {
				return err
			}
			existed, err := newEngine().Down(cmd.Context(), lw)
			if err != nil {
				return err
			}
			if !existed {
				fmt.Printf("cluster '%s' does not exist; nothing to do\n", lw.Workspace.Cluster.Name)
				return nil
			}
			fmt.Println("OK cluster deleted")
			return nil
		},
	}
}

func requireTools(ctx context.Context) error {
	if p := engine.CheckTools(ctx); len(p) > 0 {
		return model.Errorf("%s (run 'envyard doctor')", strings.Join(p, "; "))
	}
	return nil
}

// newEngine is the engine for CLI commands: logs and stages go to the terminal.
func newEngine() *engine.Engine {
	return &engine.Engine{Version: version, Out: os.Stdout, NoWait: noWait, What: "envyard " + strings.Join(os.Args[1:], " ")}
}
