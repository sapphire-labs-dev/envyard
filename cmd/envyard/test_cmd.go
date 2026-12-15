package main

import (
	"fmt"
	"slices"
	"time"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/engine"
	"github.com/sapphire-labs-dev/envyard/internal/report"
)

func testCmd() *cobra.Command {
	var f planFlags
	var deploy engine.DeployOptions
	var skipDeploy, reset, keepData, together bool
	var scenarios []string
	var junit, reportFile string
	c := &cobra.Command{
		Use:     "test " + flowArgs,
		GroupID: groupRun,
		Example: `  envyard test                                   every flow
  envyard test --flow checkout --local orders
  envyard test --scenario "payment is refused"   one scenario (also file.flowyard:42)
  envyard test --together                        one environment for every flow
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

			opt := engine.TestOptions{Plan: f.options(), Deploy: deploy, SkipDeploy: skipDeploy, Reset: reset, KeepData: keepData, Together: together}
			if len(scenarios) > 0 {
				if opt.Only, err = cat.Select(scenarios); err != nil {
					return err
				}
				names = slices.DeleteFunc(names, func(n string) bool { return cat.Flows[n].Only(opt.Only).Scenarios() == 0 })
				if len(names) == 0 {
					return fmt.Errorf("the flow '%s' has no such scenario", f.flow)
				}
			}

			eng := newEngine()
			eng.OnPlan = printPlan
			total, modes, err := eng.Test(ctx, lw, cat, names, opt)
			if err != nil {
				return err
			}

			fmt.Printf("\n%d scenario(s): %d passed, %d failed\n", total.Passed+total.Failed, total.Passed, total.Failed)
			if junit != "" {
				if err := report.WriteJUnit(junit, total); err != nil {
					return err
				}
				fmt.Println("JUnit report:", junit)
			}
			if reportFile != "" {
				meta := report.Meta{Workspace: lw.Workspace.Name, Generated: time.Now(), Modes: modes}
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
