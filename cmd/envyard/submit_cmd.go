package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/history"
	"github.com/sapphire-labs-dev/envyard/internal/model"
	"github.com/sapphire-labs-dev/envyard/internal/server"
)

func submitCmd() *cobra.Command {
	var address, team, junit string
	var f planFlags
	req := history.Request{Kind: "test"}
	c := &cobra.Command{
		Use:     "submit",
		GroupID: groupRun,
		Args:    cobra.NoArgs,
		Example: `  ENVYARD_TOKEN=... envyard submit --server https://envyard.acme.com --team checkout --tag orders=pr-42
  envyard submit --server https://envyard.acme.com --team checkout --flow orders --junit out/junit.xml`,
		Short: "Run the scenarios in an Envyard server and wait for the result (for the CI)",
		Long: "Ask an Envyard server ('envyard server') to run the scenarios of a team, show its log and wait for the result.\n" +
			"The token is read from the environment variable ENVYARD_TOKEN. It fails when a scenario does.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			token := os.Getenv("ENVYARD_TOKEN")
			if token == "" {
				return model.Errorf("set ENVYARD_TOKEN: the token that 'envyard server token' made")
			}
			if address == "" || team == "" {
				return model.Errorf("--server and --team are required")
			}
			req.Local, req.With, req.Mock, req.Tags, req.Refs = f.local, f.with, f.mock, f.tags(), loadOpts.Refs
			client := server.Client{URL: strings.TrimSuffix(address, "/"), Team: team, Token: token}
			run, err := client.Run(cmd.Context(), req, os.Stdout)
			if err != nil {
				return err
			}
			fmt.Printf("\n%s: %s/t/%s/#/history?run=%s\n", run.Status, client.URL, team, run.ID)
			if junit != "" {
				if err := client.JUnit(cmd.Context(), run.ID, junit); err != nil {
					return err
				}
				fmt.Println("JUnit report:", junit)
			}
			if run.Status != history.Passed {
				return errSilent
			}
			return nil
		},
	}
	c.Flags().StringVar(&address, "server", os.Getenv("ENVYARD_SERVER"), "where the server is (or ENVYARD_SERVER)")
	c.Flags().StringVar(&team, "team", os.Getenv("ENVYARD_TEAM"), "the team (or ENVYARD_TEAM)")
	c.Flags().StringVarP(&req.Flow, "flow", "f", "", "run only this @flow (default: all)")
	c.Flags().StringArrayVarP(&req.Scenarios, "scenario", "s", nil, "run only this scenario: its name (or a part of it) or file:line; repeatable")
	c.Flags().BoolVar(&req.Failed, "failed", false, "run only the scenarios that failed the last time that each one ran")
	c.Flags().StringSliceVar(&f.local, "local", nil, "build these services in the server, from their git refs, if the team can")
	c.Flags().StringSliceVar(&f.with, "with", nil, "also run these services for real")
	c.Flags().StringSliceVar(&f.mock, "mock", nil, "force these services to be mocked")
	c.Flags().StringSliceVar(&f.tag, "tag", nil, tagHelp)
	c.Flags().BoolVar(&req.Reset, "reset", false, "reset state before every scenario (as if each had @reset)")
	c.Flags().BoolVar(&req.Together, "together", false, togetherHelp)
	c.MarkFlagsMutuallyExclusive("flow", "together")
	c.Flags().StringVar(&junit, "junit", "", "write the JUnit XML report to this file")
	return c
}
