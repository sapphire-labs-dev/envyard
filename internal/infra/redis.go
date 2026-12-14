package infra

import (
	"fmt"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
)

type redis struct{}

const (
	redisHost = "redis"
	redisPort = 6379
)

func (redis) Name() string          { return "redis" }
func (redis) OutputNames() []string { return []string{"host", "port", "url"} }

func (redis) Outputs(string, string) map[string]string {
	return map[string]string{
		"host": redisHost,
		"port": fmt.Sprint(redisPort),
		"url":  fmt.Sprintf("redis://%s:%d", redisHost, redisPort),
	}
}

func (redis) Resources([]string) []k8s.Object {
	c := container(redisHost, "redis:7-alpine", redisPort, nil, nil, "128Mi")
	return []k8s.Object{
		k8s.Deployment(redisHost, "infra", redisHost, c, nil, nil),
		k8s.Service(redisHost, "infra", redisHost, redisPort, redisPort, 0),
	}
}

// Reset deletes every key.
func (redis) Reset(_ Flow, req *agentapi.ResetRequest) error {
	req.Redis = fmt.Sprintf("%s:%d", redisHost, redisPort)
	return nil
}
