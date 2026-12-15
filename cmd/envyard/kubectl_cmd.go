package main

import (
	"errors"
	"os"
	"os/exec"
	"strings"

	"github.com/spf13/cobra"

	"github.com/sapphire-labs-dev/envyard/internal/execx"
	"github.com/sapphire-labs-dev/envyard/internal/load"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

func kubectlCmd() *cobra.Command {
	return &cobra.Command{
		Use:     "kubectl <arguments of kubectl...>",
		GroupID: groupRun,
		Example: `  envyard kubectl get pods
  envyard kubectl logs -f deployment/orders
  envyard kubectl port-forward svc/orders 8081:8080`,
		Short: "Run kubectl on the cluster of the workspace, and never on another one",
		Long: "Run kubectl in the namespace of the flow. Envyard has its own kubeconfig, with its cluster only: your\n" +
			"kubeconfig and your current context are neither read nor changed.",
		DisableFlagParsing: true, // they are for kubectl
		RunE: func(cmd *cobra.Command, args []string) error {
			file, args, err := ownFlags(args)
			if err != nil {
				return err
			}
			if len(args) == 0 || args[0] == "-h" || args[0] == "--help" {
				return cmd.Help()
			}
			if err := staysHere(args); err != nil {
				return err
			}
			lw, err := load.File(file)
			if err != nil {
				return err
			}
			cl := execx.ClusterOf(lw.Workspace.Cluster, nil)
			exists, err := cl.Exists(cmd.Context())
			if err != nil {
				return err
			}
			if !exists {
				return model.Errorf("cluster '%s' does not exist (run 'envyard up')", cl.Name)
			}
			k := cl.Kubectl(cmd.Context(), args...)
			k.Stdin, k.Stdout, k.Stderr = os.Stdin, os.Stdout, os.Stderr
			err = k.Run()
			if exit := (*exec.ExitError)(nil); errors.As(err, &exit) {
				return errSilent // kubectl said why
			}
			return err
		},
	}
}

// ownFlags takes the flags of Envyard that come before those of kubectl.
func ownFlags(args []string) (file string, rest []string, err error) {
	file = workspaceFile
	for len(args) > 0 {
		name, value, joined := strings.Cut(args[0], "=")
		if name != "-w" && name != "--workspace" {
			break
		}
		args = args[1:]
		if !joined {
			if len(args) == 0 {
				return "", nil, model.Errorf("%s needs a file", name)
			}
			value, args = args[0], args[1:]
		}
		file = value
	}
	return file, args, nil
}

// staysHere refuses what would take kubectl to another cluster.
func staysHere(args []string) error {
	if args[0] == "config" {
		return model.Errorf("'envyard kubectl' has its own kubeconfig, with one cluster: there is nothing to configure")
	}
	for _, a := range args {
		if a == "--" { // what follows is for the container
			break
		}
		name, _, _ := strings.Cut(a, "=")
		switch name {
		case "--kubeconfig", "--context", "--cluster", "--server", "--user", "-s":
			return model.Errorf("'envyard kubectl' only works on the cluster of the workspace: %s is not allowed", name)
		}
		if strings.HasPrefix(a, "-s") && !strings.HasPrefix(a, "--") && strings.Contains(a, "://") {
			return model.Errorf("'envyard kubectl' only works on the cluster of the workspace: -s is not allowed")
		}
	}
	return nil
}
