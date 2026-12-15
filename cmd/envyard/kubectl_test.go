package main

import (
	"strings"
	"testing"
)

func TestKubectlStaysInItsCluster(t *testing.T) {
	for args, ok := range map[string]bool{
		"get pods": true, "logs -f deployment/a": true, "get cm config": true, "exec a -- sh -c --context": true,
		"rollout status deploy/a -w": true, "get pods --selector=app=a": true,
		"get pods --context prod": false, "--kubeconfig=x get pods": false, "get pods --server https://x": false,
		"get pods -s https://x": false, "get pods -shttps://x": false, "config use-context prod": false,
	} {
		if err := staysHere(strings.Fields(args)); (err == nil) != ok {
			t.Errorf("%s: %v", args, err)
		}
	}
}

func TestOwnFlags(t *testing.T) {
	workspaceFile = "default.yaml"
	for args, want := range map[string]string{
		"get pods":              "default.yaml: get pods",
		"-w a.yaml get pods -w": "a.yaml: get pods -w",
		"--workspace=a.yaml x":  "a.yaml: x",
	} {
		file, rest, err := ownFlags(strings.Fields(args))
		if got := file + ": " + strings.Join(rest, " "); err != nil || got != want {
			t.Errorf("%s: got %q %v", args, got, err)
		}
	}
}
