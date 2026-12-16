package infra

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type consul struct{}

const (
	// consulHost is where the services find Consul, and consulPort its HTTP API.
	consulHost = "consul"
	consulPort = 8500
)

func (consul) Name() string          { return "consul" }
func (consul) OutputNames() []string { return []string{"host", "port", "url"} }

func (consul) Outputs(string, string) map[string]string {
	return map[string]string{
		"host": consulHost,
		"port": fmt.Sprint(consulPort),
		"url":  fmt.Sprintf("http://%s:%d", consulHost, consulPort),
	}
}

func (consul) Resources([]string) []k8s.Object {
	c := container(consulHost, "hashicorp/consul:2.1.1", consulPort, nil, []string{"agent", "-dev", "-client=0.0.0.0"}, "192Mi")
	c["readinessProbe"] = k8s.Object{"httpGet": k8s.Object{"path": "/v1/status/leader", "port": consulPort}, "periodSeconds": 2}
	return []k8s.Object{
		k8s.Deployment(consulHost, "infra", consulHost, c, nil, nil),
		k8s.Service(consulHost, "infra", consulHost, consulPort, consulPort, 0),
	}
}

// Front is the agent: it registers the services at their proxies (see runtime.ConsulHandler).
func (consul) Front() Front {
	return Front{Host: consulHost, Port: consulPort, AgentPort: agentapi.ConsulPort}
}

// AgentEnv tells the agent where the real Consul is, and the services that the others find there.
func (consul) AgentEnv(f Flow) map[string]string {
	found := []agentapi.ConsulService{}
	for _, s := range f.Services {
		if !s.Manifest.Worker {
			found = append(found, agentapi.ConsulService{Service: s.Name, Port: s.Manifest.Port, Name: s.ConsulName(), Tags: s.Manifest.Provides.Consul.Tags})
		}
	}
	b, _ := json.Marshal(found)
	return map[string]string{"CONSUL": fmt.Sprintf("http://%s-real:%d", consulHost, consulPort), "CONSUL_SERVICES": string(b)}
}

// Prepare writes the keys.
func (consul) Prepare(agent Agent, f Flow) error {
	kv, err := keysOf(f)
	if err != nil {
		return err
	}
	if err := agent.SetUpConsul(agentapi.ConsulRequest{KV: kv}); err != nil {
		return err
	}
	f.Say("consul: %d key(s)", len(kv))
	return nil
}

// Reset puts the keys back.
func (consul) Reset(f Flow, req *agentapi.ResetRequest) error {
	kv, err := keysOf(f)
	req.Consul = &agentapi.ConsulRequest{KV: kv}
	return err
}

// Check reads the keys.
func (consul) Check(s *model.LoadedService, _ model.InfraRequirement) []string {
	if _, err := consulKV(s); err != nil {
		return []string{err.Error()}
	}
	return nil
}

// CheckAll makes sure that the services agree on the value of each key.
func (consul) CheckAll(services []*model.LoadedService) []string {
	type first struct {
		service string
		value   []byte
	}
	var out []string
	keys := map[string]first{}
	for _, s := range services {
		kv, _ := consulKV(s) // Check has told what is wrong with it
		for _, k := range model.SortedKeys(kv) {
			if f, ok := keys[k]; !ok {
				keys[k] = first{s.Name, kv[k]}
			} else if !bytes.Equal(f.value, kv[k]) {
				out = append(out, fmt.Sprintf("%s: requires.infra.consul: the key '%s' has another value in %s", s.Name, k, f.service))
			}
		}
	}
	return out
}

// keysOf are the keys that the real services ask for (CheckAll makes sure they agree).
func keysOf(f Flow) (map[string][]byte, error) {
	out := map[string][]byte{}
	for _, s := range f.Real {
		kv, err := consulKV(s)
		if err != nil {
			return nil, model.Errorf("%s: %v", s.Name, err)
		}
		for k, v := range kv {
			out[k] = []byte(f.Secrets(string(v)))
		}
	}
	return out, nil
}

// consulKV are the keys that a service asks for; those of kv win over those of kvFile.
func consulKV(s *model.LoadedService) (map[string][]byte, error) {
	req := s.Manifest.Requires.Infra[model.Consul]
	out := map[string][]byte{}
	if req.KVFile != "" {
		b, err := os.ReadFile(s.Resolve(req.KVFile))
		if err != nil {
			return nil, model.Errorf("requires.infra.consul.kvFile file not found: %s", req.KVFile)
		}
		if out, err = agentapi.ParseKV(b); err != nil {
			return nil, model.Errorf("requires.infra.consul.kvFile: %s: %v (it is what 'consul kv export' writes)", req.KVFile, err)
		}
	}
	for k, v := range req.KV {
		if strings.HasPrefix(k, "/") || k == "" {
			return nil, model.Errorf("requires.infra.consul.kv: the key '%s' must not be empty or start with '/'", k)
		}
		out[k] = []byte(v)
	}
	return out, nil
}
