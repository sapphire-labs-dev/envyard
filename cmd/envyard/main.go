// Command envyard creates ephemeral environments on kind from .flowyard scenarios.
package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

var version = "0.4.0"

// errSilent signals a failure whose details were already printed.
var errSilent = errors.New("")

func main() {
	root := &cobra.Command{
		Use:   "envyard",
		Short: "Ephemeral environments on kind: real services for your scenarios, mocks for the rest.",
		Long: `Envyard builds an ephemeral environment on kind (local Kubernetes) from your test scenarios.

You describe how services talk to each other in .flowyard files. Envyard runs for real only
the services your scenarios observe, mocks the rest from their contracts (OpenAPI/AsyncAPI),
adds the infra they need (Postgres, MySQL, CrateDB, MongoDB, Kafka, RabbitMQ, SQS, Redis, S3, Consul), then triggers each scenario and verifies
every interaction.

Getting started (in the folder of envyard-workspace.yaml):
  envyard init                        create the workspace; --from docker-compose.yml converts one
  envyard add service ../orders       write the manifest of a service from its files
  envyard doctor                      check tools, Docker, the workspace and the cluster
  envyard check                       validate the scenarios against the contracts (no cluster)
  envyard test --local orders         deploy each flow and run its scenarios
  envyard ui                          the same from the browser: map, live runs, reports`,
		Example: `  envyard plan --flow checkout                 what runs for real and what is mocked
  envyard test --flow checkout --report out/report.html
  envyard check --ref payments=feature-x       does another team's branch break my scenarios?
  envyard test --tag payments=pr-42            use a published image of a pull request`,
		Version:       version,
		SilenceUsage:  true,
		SilenceErrors: true,
	}
	root.PersistentFlags().StringVarP(&workspaceFile, "workspace", "w", "envyard-workspace.yaml", "workspace file")
	root.PersistentFlags().StringSliceVar(&refFlags, "ref", nil,
		"read a git service at another branch, tag or commit: 'payments=feature-x' (repeatable)")
	root.PersistentPreRunE = func(*cobra.Command, []string) error {
		loadOpts.Refs = map[string]string{}
		for _, r := range refFlags {
			svc, ref, ok := strings.Cut(r, "=")
			if !ok || strings.TrimSpace(svc) == "" || strings.TrimSpace(ref) == "" {
				return model.Errorf("--ref %s: expected service=ref (e.g. payments=feature-x)", r)
			}
			loadOpts.Refs[strings.TrimSpace(svc)] = strings.TrimSpace(ref)
		}
		return nil
	}
	root.AddGroup(
		&cobra.Group{ID: groupStart, Title: "Getting started:"},
		&cobra.Group{ID: groupRun, Title: "Run environments:"},
		&cobra.Group{ID: groupInspect, Title: "Inspect without a cluster:"},
	)
	root.SetHelpCommandGroupID(groupStart)
	root.SetCompletionCommandGroupID(groupStart)
	root.AddCommand(initCmd(), addCmd(), uiCmd(), checkCmd(), flowsCmd(), testCmd(), serverCmd(), submitCmd(), historyCmd(), bugCmd(), coverageCmd(), validateCmd(), planCmd(), renderCmd(), upCmd(), statusCmd(), downCmd(), kubectlCmd(), doctorCmd())

	// Ctrl+C ends what runs in order; a second one, at once
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	context.AfterFunc(ctx, stop)
	err := root.ExecuteContext(ctx)
	if ctx.Err() != nil && err != nil {
		fmt.Fprintln(os.Stderr, "\ncancelled")
		os.Exit(130)
	}
	if err != nil {
		if err != errSilent {
			fmt.Fprintln(os.Stderr, "error:", err)
		}
		os.Exit(1)
	}
}

// Command groups of `envyard --help`.
const (
	groupStart   = "start"
	groupRun     = "run"
	groupInspect = "inspect"
)

var (
	workspaceFile string
	refFlags      []string
	loadOpts      load.Options // --ref and --local svc=path
)

// loadWorkspace loads and validates; prints warnings, fails on errors.
func loadWorkspace(ctx context.Context) (*model.LoadedWorkspace, error) {
	lw, err := load.WorkspaceWith(ctx, workspaceFile, loadOpts)
	if err != nil {
		return nil, err
	}
	r := load.Validate(lw)
	for _, w := range r.Warnings {
		fmt.Fprintln(os.Stderr, "warning:", w)
	}
	if !r.OK() {
		for _, e := range r.Errors {
			fmt.Fprintln(os.Stderr, "  x", e)
		}
		return nil, model.Errorf("%d validation error(s) in workspace", len(r.Errors))
	}
	return lw, nil
}
