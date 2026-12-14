package main

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/flowyard"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// loadCatalog loads the workspace and every .flowyard under args (default: the workspace directory). With flows, only
// their scenarios are checked, and only their contracts are fetched.
func loadCatalog(ctx context.Context, args []string, flows ...string) (*model.LoadedWorkspace, *flowyard.Catalog, error) {
	lw, err := loadWorkspace(ctx)
	if err != nil {
		return nil, nil, err
	}
	if len(args) == 0 {
		args = []string{lw.Root()}
	}
	cat, err := flowyard.Load(lw, args, rel, flows...)
	if err != nil {
		return nil, nil, err
	}
	if len(cat.Files) == 0 {
		return nil, nil, model.Errorf("no %s files found in %s", flowyard.Extension, strings.Join(args, ", "))
	}
	return lw, cat, nil
}

func checkCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "check " + flowArgs,
		GroupID: groupStart,
		Example: `  envyard check
  envyard check flows/checkout.flowyard
  envyard check --ref payments=feature-x`,
		Short: "Validate .flowyard scenarios against the catalog and the contracts (no cluster needed)",
		Long: "Validate .flowyard scenarios against the catalog and the OpenAPI/AsyncAPI contracts.\n" +
			"Without arguments, every *.flowyard under the workspace directory is checked.",
		RunE: func(cmd *cobra.Command, args []string) error {
			lw, cat, err := loadCatalog(cmd.Context(), args)
			if err != nil {
				return err
			}
			nErr, nWarn := 0, 0
			for _, d := range cat.Diagnostics {
				fmt.Println(d)
				if d.Warning {
					nWarn++
				} else {
					nErr++
				}
			}
			scenarios := 0
			for _, fl := range cat.Flows {
				scenarios += fl.Scenarios()
			}
			printSources(lw, lw.Names())
			fmt.Printf("\n%d file(s), %d flow(s), %d scenario(s): %d error(s), %d warning(s)\n",
				len(cat.Files), len(cat.Flows), scenarios, nErr, nWarn)
			if nErr > 0 {
				return errSilent
			}
			return nil
		},
	}
}

func flowsCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "flows " + flowArgs,
		GroupID: groupInspect,
		Short:   "List the flows found in .flowyard files and what each one needs for real",
		RunE: func(cmd *cobra.Command, args []string) error {
			_, cat, err := loadCatalog(cmd.Context(), args)
			if err != nil {
				return err
			}
			for _, name := range cat.Names() {
				fl := cat.Flows[name]
				status := "ok"
				if n := len(cat.Errors(name)); n > 0 {
					status = fmt.Sprintf("%d error(s), run 'envyard check'", n)
				}
				fmt.Printf("%s  [%s]\n", name, status)
				fmt.Printf("  files:      %s\n", fl.Origin())
				fmt.Printf("  real:       %s\n", strings.Join(fl.Participants(), ", "))
				if e := fl.Entrypoint(); e != "" {
					fmt.Printf("  entrypoint: %s\n", e)
				}
				for _, b := range []string{model.Kafka, model.RabbitMQ, model.SQS} {
					if t := fl.Topics(b); len(t) > 0 {
						fmt.Printf("  %-11s %s\n", b+":", strings.Join(t, ", "))
					}
				}
				fmt.Println()
			}
			return nil
		},
	}
}

// rel shortens paths for messages when they are under the current directory.
func rel(p string) string {
	wd, err := os.Getwd()
	if err != nil {
		return p
	}
	abs, err := filepath.Abs(p)
	if err != nil {
		return p
	}
	if r, err := filepath.Rel(wd, abs); err == nil && !strings.HasPrefix(r, "..") {
		return r
	}
	return p
}
