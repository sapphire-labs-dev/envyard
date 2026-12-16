package main

import (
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
)

func testCmd() *cobra.Command {
	var f planFlags
	var deploy engine.DeployOptions
	var skipDeploy, reset, keepData, together bool
	var failed bool
	var scenarios []string
	var junit, reportFile, uses string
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
		RunE: func(cmd *cobra.Command, args []string) error {
			ctx := cmd.Context()
			if err := requireTools(ctx); err != nil {
				return err
			}
			f.useWorkingCopies()
			var only []string
			if f.flow != "" {
				only = []string{f.flow}
			}
			lw, cat, err := loadCatalog(ctx, args, only...)
			if err != nil {
				return err
			}
			names := cat.Names()
			if f.flow != "" {
				names = []string{f.flow}
			}

			if uses != "" {
				if names, err = flowsThatRun(lw, cat, names, uses, f.options()); err != nil {
					return err
				}
			}
			opt := engine.TestOptions{Plan: f.options(), Deploy: deploy, SkipDeploy: skipDeploy, Reset: reset, KeepData: keepData, Together: together}
			run := history.New("cli", history.Request{Kind: "test", Flow: f.flow, Scenarios: scenarios, Failed: failed, Local: f.asked,
				With: f.with, Mock: f.mock, Tags: f.tags(), Refs: loadOpts.Refs, Reset: reset, SkipBuild: deploy.SkipBuild,
				SkipDeploy: skipDeploy, Together: together})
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
			if len(total.Cases) > 0 || runErr == nil {
				err := store.Save(run)
				if err == nil && len(total.Cases) > 0 {
					err = report.Write(store.ReportFile(run.ID), total, meta)
				}
				if err != nil {
					fmt.Fprintln(os.Stderr, "warning: the run is not in the history:", err)
				}
			}
			if runErr != nil {
				return runErr
			}

			fmt.Printf("\n%d scenario(s): %d passed, %d failed\n", total.Passed+total.Failed, total.Passed, total.Failed)
			if junit != "" {
				if err := report.WriteJUnit(junit, total); err != nil {
					return err
				}
				fmt.Println("JUnit report:", junit)
			}
			if reportFile != "" {
				if err := report.Write(reportFile, total, meta); err != nil {
					return err
				}
				fmt.Println("HTML report:", reportFile)
			}
			if total.Failed > 0 {
				return errSilent
			}
			return nil
		},
	}
	c.Flags().StringVarP(&f.flow, "flow", "f", "", "run only this @flow (default: all)")
	c.Flags().StringArrayVarP(&scenarios, "scenario", "s", nil, "run only this scenario: its name (or a part of it) or file:line; repeatable")
	c.Flags().BoolVar(&failed, "failed", false, "run only the scenarios that failed the last time that each one ran")
	c.Flags().StringVar(&uses, "uses", "", "run only the flows in which this service runs for real")
	c.Flags().StringSliceVar(&f.local, "local", nil, localHelp)
	c.Flags().StringSliceVar(&f.with, "with", nil, "also run these services for real")
	c.Flags().StringSliceVar(&f.mock, "mock", nil, "force these services to be mocked")
	c.Flags().StringSliceVar(&f.tag, "tag", nil, tagHelp)
	deployFlags(c, &deploy)
	c.Flags().BoolVar(&skipDeploy, "skip-deploy", false, "run against what is already deployed (after 'up')")
	c.Flags().BoolVar(&reset, "reset", false, "reset state before every scenario (as if each had @reset)")
	c.Flags().BoolVar(&keepData, "keep-data", false, "when the environment is already up, keep the data of other runs (default: clean it once)")
	c.Flags().BoolVar(&together, "together", false, togetherHelp)
	c.MarkFlagsMutuallyExclusive("flow", "together")
	c.Flags().StringVar(&junit, "junit", "", "write a JUnit XML report to this file")
	c.Flags().StringVar(&reportFile, "report", "", "write an HTML report (sequence diagram per scenario) to this file")
	return c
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
