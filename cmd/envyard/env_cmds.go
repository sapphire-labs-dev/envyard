package main

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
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
}

const flowArgs = "[.flowyard files or directories...]"

const localHelp = "build these services here instead of using published images: 'orders', 'all', or " +
	"'orders=../orders' to use a working copy (repeatable)"

const tagHelp = "image tag of published services: 'pr-42' for all, 'payments=pr-42' for one (repeatable; default: the service's version in the workspace, then defaults.imageTag)"

// options turns the flags into plan options; --tag accepts a default tag and svc=tag overrides.
func (f *planFlags) options() plan.Options {
	o := plan.Options{Local: f.local, With: f.with, Mock: f.mock, Tags: map[string]string{}}
	for _, t := range f.tag {
		if svc, tag, ok := strings.Cut(t, "="); ok {
			o.Tags[strings.TrimSpace(svc)] = strings.TrimSpace(tag)
		} else {
			o.ImageTag = strings.TrimSpace(t)
		}
	}
	return o
}

// useWorkingCopies turns '--local svc=path' into a path override (read the service from that folder,
// e.g. your working copy) and leaves only service names in f.local.
func (f *planFlags) useWorkingCopies() {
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
	c.Flags().StringVarP(&f.flow, "flow", "f", "", "the @flow('name') of the .flowyard scenarios to run (required)")
	c.Flags().StringSliceVar(&f.local, "local", nil, localHelp)
	c.Flags().StringSliceVar(&f.with, "with", nil, "also run these services for real")
	c.Flags().StringSliceVar(&f.mock, "mock", nil, "force these services to be mocked")
	c.Flags().StringSliceVar(&f.tag, "tag", nil, tagHelp)
	_ = c.MarkFlagRequired("flow")
}

// makePlan loads the workspace, finds the @flow in the .flowyard files (args, default: workspace dir) and slices.
func (f *planFlags) makePlan(args []string) (*model.LoadedWorkspace, *plan.Plan, error) {
	f.useWorkingCopies()
	lw, err := loadWorkspace()
	if err != nil {
		return nil, nil, err
	}
	if len(args) == 0 {
		args = []string{lw.Root()}
	}
	cat, err := flowyard.Load(lw, args, rel)
	if err != nil {
		return nil, nil, err
	}
	fl, err := cat.Get(f.flow)
	if err != nil {
		return nil, nil, err
	}
	p, err := engine.PlanFor(lw, fl, f.options())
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
		RunE: func(*cobra.Command, []string) error {
			lw, err := load.Workspace(workspaceFile)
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
		Use:     "plan --flow <name> " + flowArgs,
		GroupID: groupInspect,
		Example: `  envyard plan --flow checkout
  envyard plan --flow orders --with payments`,
		Short: "Show what a flow needs: real services, mocks and infra (derived from its scenarios)",
		RunE: func(_ *cobra.Command, args []string) error {
			lw, p, err := f.makePlan(args)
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
				what := "databases"
				if cap == "s3" {
					what = "buckets"
				}
				dbs = "  (" + what + ": " + strings.Join(p.Infra[cap], ", ") + ")"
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
		Use:     "render --flow <name> " + flowArgs,
		GroupID: groupInspect,
		Short:   "Write the Kubernetes manifests for a flow (no cluster needed)",
		RunE: func(_ *cobra.Command, args []string) error {
			lw, p, err := f.makePlan(args)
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
				[]byte(render.KindConfig(lw.Workspace.Cluster.HostPort, lw.Workspace.Registry.Local)), 0o644); err != nil {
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
	var timeout string
	var skipBuild bool
	c := &cobra.Command{
		Use:     "up --flow <name> " + flowArgs,
		GroupID: groupRun,
		Example: `  envyard up --flow checkout --local orders
  envyard up --flow checkout --local orders=../orders   # your working copy`,
		Short: "Create/reuse the kind cluster, build local services, deploy the flow and wait",
		RunE: func(_ *cobra.Command, args []string) error {
			if err := requireTools(); err != nil {
				return err
			}
			lw, p, err := f.makePlan(args)
			if err != nil {
				return err
			}
			printPlan(lw, p)
			cl, resources, err := newEngine().Deploy(lw, p, skipBuild, timeout)
			if err != nil {
				return err
			}

			fmt.Printf("\nOK flow '%s' is up\n", p.Flow)
			if p.Entrypoint != "" {
				fmt.Printf("  entrypoint %s -> http://localhost:%d\n", p.Entrypoint, lw.Workspace.Cluster.HostPort)
			}
			fmt.Printf("  other services: kubectl --context %s -n %s port-forward svc/<name> <localPort>:<port>\n",
				cl.Context(), k8s.Namespace)
			fmt.Println("  manifests:", resources)
			return nil
		},
	}
	f.register(c)
	c.Flags().StringVar(&timeout, "timeout", "300s", "rollout timeout per deployment")
	c.Flags().BoolVar(&skipBuild, "skip-build", false, "do not rebuild --local images (reuse what is in Docker)")
	return c
}

func statusCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "status",
		GroupID: groupRun,
		Short:   "Show the deployments, pods and services of the active flow",
		RunE: func(*cobra.Command, []string) error {
			lw, err := load.Workspace(workspaceFile)
			if err != nil {
				return err
			}
			cl := execx.Cluster{Name: lw.Workspace.Cluster.Name}
			if !cl.Exists() {
				fmt.Printf("cluster '%s' does not exist (run 'envyard up')\n", cl.Name)
				return errSilent
			}
			flow := cl.ActiveFlow()
			if flow == "" {
				flow = "(none)"
			}
			fmt.Println("active flow:", flow)
			return cl.Status()
		},
	}
}

func downCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "down",
		GroupID: groupRun,
		Short:   "Delete the kind cluster (and everything in it)",
		RunE: func(*cobra.Command, []string) error {
			lw, err := load.Workspace(workspaceFile)
			if err != nil {
				return err
			}
			cl := execx.Cluster{Name: lw.Workspace.Cluster.Name}
			if !cl.Exists() {
				fmt.Printf("cluster '%s' does not exist; nothing to do\n", cl.Name)
				return nil
			}
			if err := cl.Delete(); err != nil {
				return err
			}
			fmt.Println("OK cluster deleted")
			return nil
		},
	}
}

func requireTools() error {
	if p := engine.CheckTools(nil); len(p) > 0 {
		return model.Errorf("%s (run 'envyard doctor')", strings.Join(p, "; "))
	}
	return nil
}

func publishCmd() *cobra.Command {
	var tag string
	var all bool
	c := &cobra.Command{
		Use:     "publish [service...] --tag <tag>",
		GroupID: groupImages,
		Example: `  envyard publish --all --tag main
  envyard publish payments --tag pr-42`,
		Short: "Build services and push their images (what each team's CI does)",
		Long: "Build services from their folders and push repository:tag.\n" +
			"With registry.local in the workspace, images go to the local registry (localhost:5001), which\n" +
			"the kind cluster uses as a mirror; otherwise they are pushed to their repository (docker login first).",
		RunE: func(_ *cobra.Command, args []string) error {
			lw, err := loadWorkspace()
			if err != nil {
				return err
			}
			if all {
				args = lw.Names()
			}
			if len(args) == 0 {
				return model.Errorf("name the services to publish, or use --all (known: %s)", strings.Join(lw.Names(), ", "))
			}
			if tag, err = engine.PublishTag(lw, tag); err != nil {
				return err
			}
			if err := newEngine().Publish(lw, args, tag); err != nil {
				return err
			}
			fmt.Printf("\nOK published %d image(s) with tag '%s'\n", len(args), tag)
			return nil
		},
	}
	c.Flags().StringVar(&tag, "tag", "", "image tag (required without registry.local; default: defaults.imageTag)")
	c.Flags().BoolVar(&all, "all", false, "publish every service of the catalog")
	return c
}

// newEngine is the engine for CLI commands: logs and stages go to the terminal.
func newEngine() *engine.Engine { return &engine.Engine{Version: version, Out: os.Stdout} }
