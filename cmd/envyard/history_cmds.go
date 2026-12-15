package main

import (
	"fmt"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/coverage"
	"github.com/sapphire-labs-dev/envyard/internal/history"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func historyCmd() *cobra.Command {
	var last int
	c := &cobra.Command{
		Use:     "history",
		GroupID: groupInspect,
		Args:    cobra.NoArgs,
		Short:   "Show the last runs: flaky and slower scenarios, and what the failures have in common",
		RunE: func(*cobra.Command, []string) error {
			lw, err := load.File(workspaceFile)
			if err != nil {
				return err
			}
			store := history.Open(lw.Root())
			runs := store.List()
			if len(runs) == 0 {
				fmt.Println("no runs yet: envyard test")
				return nil
			}
			for _, r := range runs[:min(max(last, 0), len(runs))] {
				what := strings.TrimSpace(r.Request.Kind + " " + r.Request.Flow)
				fmt.Printf("  %s  %-9s  %-24s", r.ID, r.Status, what)
				if r.Request.Kind == "test" {
					fmt.Printf("  %d passed, %d failed", r.Passed, r.Failed)
				}
				fmt.Println()
			}
			in := store.Insights(lw.Workspace.Failures)
			fmt.Printf("\nIn the last %d test run(s):\n", in.Runs)
			section := func(title string, pick func(history.Scenario) bool) {
				header := title
				for _, s := range in.Scenarios {
					if pick(s) {
						if header != "" {
							fmt.Printf("\n  %s\n", header)
							header = ""
						}
						fmt.Println("   ", s)
					}
				}
			}
			section("Flaky (. passed, x failed)", func(s history.Scenario) bool { return s.Flaky })
			section("Slower than usual", func(s history.Scenario) bool { return s.Slower && !s.Flaky })
			section("Failing", func(s history.Scenario) bool { return !s.Flaky && strings.HasSuffix(s.Results, "f") })
			if len(in.Causes) > 0 {
				fmt.Println("\n  Failures by cause")
			}
			for _, cause := range in.Causes {
				fmt.Printf("    %3dx  %-10s %s  (%d scenario(s), last in %s)\n", cause.Times, cause.Category, cause.Signature, len(cause.Scenarios), cause.LastRun)
			}
			return nil
		},
	}
	c.Flags().IntVarP(&last, "last", "n", 10, "how many runs to list")
	return c
}

func bugCmd() *cobra.Command {
	var id string
	c := &cobra.Command{
		Use:     "bug [scenario]",
		GroupID: groupInspect,
		Args:    cobra.MaximumNArgs(1),
		Example: `  envyard bug                         the first failure of the last run that has one
  envyard bug "payment is refused"`,
		Short: "Print a failed scenario as a bug report in Markdown: steps, error, last exchanges, versions",
		RunE: func(_ *cobra.Command, args []string) error {
			lw, err := load.File(workspaceFile)
			if err != nil {
				return err
			}
			store := history.Open(lw.Root())
			for _, r := range store.Records() {
				if id != "" && r.ID != id {
					continue
				}
				for _, c := range r.Cases {
					_, name, _ := strings.Cut(c.Key, "::")
					if c.OK || (len(args) > 0 && !strings.Contains(strings.ToLower(name), strings.ToLower(args[0]))) {
						continue
					}
					if run := store.Get(r.ID); run != nil {
						if text, ok := run.Bug(c.Key); ok {
							fmt.Print(text)
							return nil
						}
					}
				}
			}
			return model.Errorf("no such failure in the history (envyard history lists the runs)")
		},
	}
	c.Flags().StringVar(&id, "run", "", "look only in this run")
	return c
}

func coverageCmd() *cobra.Command {
	var service string
	var all bool
	c := &cobra.Command{
		Use:     "coverage",
		GroupID: groupInspect,
		Args:    cobra.NoArgs,
		Short:   "Compare the contracts with what the scenarios declare and with what happened in the last runs",
		Long: "For each service, which answers of its OpenAPI and which messages the scenarios have a line for (declared),\n" +
			"which ones happened in the last runs while it ran for real (observed), and which ones nobody touches.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			lw, cat, err := loadCatalog(cmd.Context(), nil)
			if err != nil {
				return err
			}
			if service != "" {
				if _, err := lw.Service(service); err != nil {
					return err
				}
			}
			mark := func(is bool, text string) string {
				if is {
					return text
				}
				return "-"
			}
			for _, s := range coverage.Of(lw, cat, history.Open(lw.Root()).Observed()) {
				if service != "" && s.Name != service {
					continue
				}
				n, declared, observed := s.Count()
				fmt.Printf("%s: %d in the contract, %d declared, %d observed\n", s.Name, n, declared, observed)
				if s.Problem != "" {
					fmt.Println("  x", s.Problem)
				}
				for _, i := range s.Items {
					if !all && service == "" && i.Declared && i.Observed && !i.Unknown {
						continue
					}
					what := i.Name
					if i.Kind == "http" {
						what += " " + i.Status
					} else {
						what = i.Kind + " " + what
					}
					note := ""
					if i.Unknown {
						note = "  not in the contract"
					}
					fmt.Printf("  %-9s %-9s %s%s\n", mark(i.Declared, "declared"), mark(i.Observed, "observed"), what, note)
				}
			}
			return nil
		},
	}
	c.Flags().StringVar(&service, "service", "", "only this service, with everything in its contract")
	c.Flags().BoolVar(&all, "all", false, "also list what is both declared and observed")
	return c
}
