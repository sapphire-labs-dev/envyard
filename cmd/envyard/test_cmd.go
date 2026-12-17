package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/history"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/plan"
	"github.com/sapphire-labs-dev/envyard/internal/report"
	"github.com/sapphire-labs-dev/envyard/internal/runner"
)

// testArgs are the flags of 'envyard test'.
type testArgs struct {
	f                                   planFlags
	deploy                              engine.DeployOptions
	skipDeploy, reset, keepData, failed bool
	together                            bool
	scenarios                           []string
	junit, reportFile, uses             string
}

func testCmd() *cobra.Command {
	var t testArgs
	c := &cobra.Command{
		Use:     "test " + flowArgs,
		GroupID: groupRun,
		Example: `  envyard test                                   every flow
  envyard test --flow checkout --local orders
  envyard test --scenario "payment is refused"   one scenario (also file.flowyard:42)
  envyard test --together                        one environment for every flow
  envyard test --failed                          only what failed the last time
  envyard test --uses payments --tag payments=1.4  a version, in every flow that runs it
  envyard test --skip-deploy --reset             reuse what 'up' deployed
  envyard test --junit out/junit.xml --report out/report.html`,
		Short: "Deploy each @flow and run its scenarios: trigger the When, verify every Then",
		Long: "Deploy each @flow (or only --flow) and run its scenarios.\n" +
			"Every real service runs behind a recording proxy; an in-cluster agent performs the actions,\n" +
			"reads Kafka and collects what each service received, so the Then lines can be verified.",
		RunE: func(cmd *cobra.Command, args []string) error { return t.run(cmd.Context(), args) },
	}
	c.Flags().StringVarP(&t.f.flow, "flow", "f", "", "run only this @flow (default: all)")
	c.Flags().StringArrayVarP(&t.scenarios, "scenario", "s", nil, "run only this scenario: its name (or a part of it) or file:line; repeatable")
	c.Flags().BoolVar(&t.failed, "failed", false, "run only the scenarios that failed the last time that each one ran")
	c.Flags().StringVar(&t.uses, "uses", "", "run only the flows in which this service runs for real")
	c.Flags().StringSliceVar(&t.f.local, "local", nil, localHelp)
	c.Flags().StringSliceVar(&t.f.with, "with", nil, "also run these services for real")
	c.Flags().StringSliceVar(&t.f.mock, "mock", nil, "force these services to be mocked")
	c.Flags().StringSliceVar(&t.f.tag, "tag", nil, tagHelp)
	deployFlags(c, &t.deploy)
	c.Flags().BoolVar(&t.skipDeploy, "skip-deploy", false, "run against what is already deployed (after 'up')")
	c.Flags().BoolVar(&t.reset, "reset", false, "reset state before every scenario (as if each had @reset)")
	c.Flags().BoolVar(&t.keepData, "keep-data", false, "when the environment is already up, keep the data of other runs (default: clean it once)")
	c.Flags().BoolVar(&t.together, "together", false, togetherHelp)
	c.MarkFlagsMutuallyExclusive("flow", "together")
	c.Flags().StringVar(&t.junit, "junit", "", "write a JUnit XML report to this file")
	c.Flags().StringVar(&t.reportFile, "report", "", "write an HTML report (sequence diagram per scenario) to this file")
	return c
}

func (t *testArgs) run(ctx context.Context, args []string) error {
	if err := requireTools(ctx); err != nil {
		return err
	}
	t.f.useWorkingCopies()
	lw, cat, names, err := t.flows(ctx, args)
	if err != nil {
		return err
	}
	opt := engine.TestOptions{Plan: t.f.options(), Deploy: t.deploy, SkipDeploy: t.skipDeploy, Reset: t.reset, KeepData: t.keepData, Together: t.together}
	run := history.New("cli", t.request())
	store := history.Open(lw.Root())
	if opt.Only, names, err = store.Choose(cat, names, run.Request); err != nil {
		return err
	}
	if len(names) == 0 {
		fmt.Println("no scenario failed the last time that it ran")
		return nil
	}

	eng := newEngine()
	eng.OnPlan = printPlan
	eng.Out = io.MultiWriter(os.Stdout, run)
	eng.OnEvent = func(ev engine.Event) { run.Event(lw.Root(), ev) }
	total, modes, runErr := eng.Test(ctx, lw, cat, names, opt)
	meta := report.Meta{Workspace: lw.Workspace.Name, Generated: time.Now(), Modes: modes}
	run.SetResult(lw, &total, meta)
	run.Finish(runErr)
	keep(store, run, total, meta, runErr)
	if runErr != nil {
		return runErr
	}

	fmt.Printf("\n%d scenario(s): %d passed, %d failed\n", total.Passed+total.Failed, total.Passed, total.Failed)
	if err := t.writeReports(total, meta); err != nil {
		return err
	}
	if total.Failed > 0 {
		return errSilent
	}
	return nil
}

// flows are those that this run is about: --flow, or all of them, and with --uses only those that run that service.
func (t *testArgs) flows(ctx context.Context, args []string) (*model.LoadedWorkspace, *flowyard.Catalog, []string, error) {
	var only []string
	if t.f.flow != "" {
		only = []string{t.f.flow}
	}
	lw, cat, err := loadCatalog(ctx, args, only...)
	if err != nil {
		return nil, nil, nil, err
	}
	names := cat.Names()
	if t.f.flow != "" {
		names = []string{t.f.flow}
	}
	if t.uses != "" {
		names, err = flowsThatRun(lw, cat, names, t.uses, t.f.options())
	}
	return lw, cat, names, err
}

func (t *testArgs) request() history.Request {
	return history.Request{Kind: "test", Flow: t.f.flow, Scenarios: t.scenarios, Failed: t.failed, Local: t.f.asked,
		With: t.f.with, Mock: t.f.mock, Tags: t.f.tags(), Refs: loadOpts.Refs, Reset: t.reset, SkipBuild: t.deploy.SkipBuild,
		SkipDeploy: t.skipDeploy, Together: t.together}
}

// keep puts the run in the history, with its report, unless nothing ran because of an error.
func keep(store *history.Store, run *history.Run, total runner.Result, meta report.Meta, runErr error) {
	if len(total.Cases) == 0 && runErr != nil {
		return
	}
	err := store.Save(run)
	if err == nil && len(total.Cases) > 0 {
		err = report.Write(store.ReportFile(run.ID), total, meta)
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "warning: the run is not in the history:", err)
	}
}

func (t *testArgs) writeReports(total runner.Result, meta report.Meta) error {
	if t.junit != "" {
		if err := report.WriteJUnit(t.junit, total); err != nil {
			return err
		}
		fmt.Println("JUnit report:", t.junit)
	}
	if t.reportFile != "" {
		if err := report.Write(t.reportFile, total, meta); err != nil {
			return err
		}
		fmt.Println("HTML report:", t.reportFile)
	}
	return nil
}

// flowsThatRun are the flows in which a service runs for real.
func flowsThatRun(lw *model.LoadedWorkspace, cat *flowyard.Catalog, names []string, service string, opt plan.Options) ([]string, error) {
	if _, err := lw.Service(service); err != nil {
		return nil, err
	}
	var out []string
	for _, name := range names {
		fl, err := cat.Get(name)
		if err != nil { // who runs it says what is wrong
			if cat.Flows[name] != nil {
				out = append(out, name)
			}
			continue
		}
		if p, err := engine.PlanFor(lw, fl, opt); err != nil || p.Real(service) { // who runs it says what is wrong
			out = append(out, name)
		}
	}
	if len(out) == 0 {
		return nil, model.Errorf("%s does not run for real in any flow", service)
	}
	return out, nil
}
