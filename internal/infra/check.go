package infra

import (
	"fmt"

	"github.com/sapphire-labs-dev/envyard/internal/model"
)

// options are the fields of a requirement that only one capability has.
var options = []struct {
	names, of string
	set       func(model.InfraRequirement) bool
}{
	{"buckets are", "s3", func(r model.InfraRequirement) bool { return len(r.Buckets) > 0 }},
	{"definitions are", model.RabbitMQ, func(r model.InfraRequirement) bool { return r.Definitions != "" }},
	{"scripts are", "cratedb", func(r model.InfraRequirement) bool { return len(r.Scripts) > 0 }},
	{"kv and kvFile are", model.Consul, func(r model.InfraRequirement) bool { return len(r.KV) > 0 || r.KVFile != "" }},
}

// CheckRequirement says what is wrong with what a service asks of a capability.
func CheckRequirement(s *model.LoadedService, c Capability) []string {
	var out []string
	req := s.Manifest.Requires.Infra[c.Name()]
	for _, o := range options {
		if c.Name() != o.of && o.set(req) {
			out = append(out, fmt.Sprintf("requires.infra.%s: %s only for %s", c.Name(), o.names, o.of))
		}
	}
	if checker, ok := As[Checker](c); ok {
		out = append(out, checker.Check(s, req)...)
	}
	return out
}

// CheckAgreement says where the services do not agree on what they ask for.
func CheckAgreement(lw *model.LoadedWorkspace) []string {
	var out []string
	for _, name := range Names() {
		checker, ok := As[AllChecker](all[name])
		if !ok {
			continue
		}
		var services []*model.LoadedService
		for _, s := range lw.Names() {
			if _, asks := lw.Services[s].Manifest.Requires.Infra[name]; asks {
				services = append(services, lw.Services[s])
			}
		}
		out = append(out, checker.CheckAll(services)...)
	}
	return out
}
