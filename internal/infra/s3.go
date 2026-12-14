package infra

import (
	"fmt"
	"regexp"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type s3 struct{}

const s3Host = "s3"

// What the agent and the services use to reach the S3 capability.
const (
	s3Address   = "s3:9000"
	s3AccessKey = "envyard"
	s3SecretKey = "envyard-secret"
	s3Region    = "us-east-1"
	s3Port      = 9000
)

func (s3) Name() string { return "s3" }

func (s3) OutputNames() []string {
	return []string{"accessKey", "host", "port", "region", "secretKey", "url"}
}

func (s3) Outputs(string, string) map[string]string {
	return map[string]string{
		"host":      s3Host,
		"port":      fmt.Sprint(s3Port),
		"url":       "http://" + s3Address,
		"accessKey": s3AccessKey,
		"secretKey": s3SecretKey,
		"region":    s3Region,
	}
}

// Resources run RustFS. The agent creates the buckets.
func (s3) Resources([]string) []k8s.Object {
	c := container(s3Host, "rustfs/rustfs:1.0.7", s3Port,
		map[string]string{"RUSTFS_ACCESS_KEY": s3AccessKey, "RUSTFS_SECRET_KEY": s3SecretKey}, nil, "256Mi")
	return []k8s.Object{
		k8s.Deployment(s3Host, "infra", s3Host, c, nil, nil),
		k8s.Service(s3Host, "infra", s3Host, s3Port, s3Port, 0),
	}
}

// AgentEnv tells the agent where the storage is.
func (s3) AgentEnv(Flow) map[string]string {
	return map[string]string{"S3_ENDPOINT": s3Address, "S3_ACCESS_KEY": s3AccessKey, "S3_SECRET_KEY": s3SecretKey, "S3_REGION": s3Region}
}

// ContentName is what it has.
func (s3) ContentName() string { return "buckets" }

// Contents are the buckets that the services ask for.
func (s3) Contents(services []*model.LoadedService) []string {
	var out []string
	for _, s := range services {
		out = append(out, s.Manifest.Requires.Infra["s3"].Buckets...)
	}
	return out
}

// Prepare creates the buckets.
func (s3) Prepare(agent Agent, f Flow) error {
	if len(f.Contents) == 0 {
		return nil
	}
	if err := agent.CreateBuckets(f.Contents); err != nil {
		return err
	}
	for _, b := range f.Contents {
		f.Say("bucket %s", b)
	}
	return nil
}

// Reset deletes every object.
func (s3) Reset(_ Flow, req *agentapi.ResetRequest) error {
	req.S3 = true
	return nil
}

var bucketName = regexp.MustCompile(`^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$`)

// Check checks the names of the buckets.
func (s3) Check(_ *model.LoadedService, req model.InfraRequirement) []string {
	var out []string
	for _, b := range req.Buckets {
		if !bucketName.MatchString(b) {
			out = append(out, fmt.Sprintf("requires.infra.s3: invalid bucket name '%s' (3 to 63 lowercase letters, digits, dots and hyphens)", b))
		}
	}
	return out
}
