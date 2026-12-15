package main

import (
	"fmt"
	"os"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/server"
)

func serverCmd() *cobra.Command {
	var file string
	c := &cobra.Command{
		Use:     "server",
		GroupID: groupStart,
		Args:    cobra.NoArgs,
		Example: `  envyard server token ana            make the token of somebody
  envyard server -c envyard-server.yaml`,
		Short: "Serve the UI and an API to several teams, which share one cluster",
		Long: "Serve the UI and an API to several teams. Each team has a workspace, a queue of runs and a namespace of its own\n" +
			"in a kind cluster that only the server uses. People log in with a token; the CI sends runs with 'envyard submit'.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, err := server.Load(file)
			if err != nil {
				return err
			}
			if err := requireTools(cmd.Context()); err != nil {
				return err
			}
			s, err := server.New(cfg, version)
			if err != nil {
				return err
			}
			return s.Run(cmd.Context(), os.Stdout)
		},
	}
	c.Flags().StringVarP(&file, "config", "c", "envyard-server.yaml", "the configuration of the server")
	c.AddCommand(&cobra.Command{
		Use:   "token <name>",
		Short: "Make a token for a user, and print what goes in the configuration",
		Args:  cobra.ExactArgs(1),
		RunE: func(_ *cobra.Command, args []string) error {
			token, hash := server.NewToken()
			fmt.Printf("The token of %s, which is only shown now:\n\n  %s\n\nIn the configuration of the server:\n\nusers:\n  %s:\n    token: %s\n    teams: []\n",
				args[0], token, args[0], hash)
			return nil
		},
	})
	return c
}
