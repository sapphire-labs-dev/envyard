package infra

import (
	"fmt"
	"os"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type cratedb struct{}

const (
	crateHost     = "cratedb"
	cratePort     = 5432 // it talks as PostgreSQL does
	crateHTTPPort = 4200
	crateUser     = "crate"
)

func (cratedb) Name() string       { return "cratedb" }
func (cratedb) Language() Language { return Crate }

func (cratedb) OutputNames() []string {
	return []string{"host", "httpPort", "httpUrl", "jdbcUrl", "password", "port", "schema", "url", "username"}
}

// Outputs of CrateDB have a schema instead of a database: it takes the database of a connection as the schema of the
// tables that do not say theirs.
func (cratedb) Outputs(service, database string) map[string]string {
	schema := DatabaseName(service, database)
	return map[string]string{
		"host":     crateHost,
		"port":     fmt.Sprint(cratePort),
		"httpPort": fmt.Sprint(crateHTTPPort),
		"httpUrl":  fmt.Sprintf("http://%s:%d", crateHost, crateHTTPPort),
		"schema":   schema,
		"username": crateUser,
		"password": "",
		"jdbcUrl":  fmt.Sprintf("jdbc:postgresql://%s:%d/%s", crateHost, cratePort, schema),
		"url":      fmt.Sprintf("postgres://%s@%s:%d/%s", crateUser, crateHost, cratePort, schema),
	}
}

// URL has its own scheme: the agent treats CrateDB in another way than PostgreSQL.
func (cratedb) URL(service, database string) string {
	return fmt.Sprintf("crate://%s@%s:%d/%s", crateUser, crateHost, cratePort, DatabaseName(service, database))
}

// Resources ignores the schemas: CrateDB creates them with their first table.
func (cratedb) Resources([]string) []k8s.Object {
	c := container(crateHost, "crate:6.5.2", cratePort, map[string]string{"CRATE_HEAP_SIZE": "384m"},
		[]string{"crate", "-Cdiscovery.type=single-node", "-Ccluster.routing.allocation.disk.threshold_enabled=false"}, "1Gi")
	c["readinessProbe"] = k8s.Object{"httpGet": k8s.Object{"path": "/", "port": crateHTTPPort}, "periodSeconds": 2}
	svc := k8s.Service(crateHost, "infra", crateHost, cratePort, cratePort, 0)
	spec := svc["spec"].(k8s.Object)
	spec["ports"] = append(spec["ports"].([]any), k8s.Object{"name": "http", "port": crateHTTPPort, "targetPort": crateHTTPPort})
	return []k8s.Object{k8s.Deployment(crateHost, "infra", crateHost, c, nil, nil), svc}
}

// Contents are the databases of the services.
func (cratedb) Contents(services []*model.LoadedService) []string {
	return databasesOf("cratedb", services)
}

// Reset empties the databases.
func (c cratedb) Reset(f Flow, req *agentapi.ResetRequest) error {
	for _, db := range f.Contents {
		req.Databases = append(req.Databases, c.URL("", db))
	}
	return nil
}

// Prepare runs the .sql files of the services.
func (c cratedb) Prepare(agent Agent, f Flow) error {
	for _, s := range f.Real {
		req := s.Manifest.Requires.Infra["cratedb"]
		for _, file := range req.Scripts {
			b, err := os.ReadFile(s.Resolve(file))
			if err == nil {
				_, err = agent.SQL(agentapi.SQLRequest{URL: c.URL(s.Name, req.Database), SQL: string(b), Script: true})
			}
			if err != nil {
				return model.Errorf("%s: %s: %v", s.Name, file, err)
			}
			f.Say("cratedb: %s of %s", file, s.Name)
		}
	}
	return nil
}

// Check looks for the .sql files.
func (cratedb) Check(s *model.LoadedService, req model.InfraRequirement) []string {
	var out []string
	for _, f := range req.Scripts {
		if st, err := os.Stat(s.Resolve(f)); err != nil || st.IsDir() {
			out = append(out, fmt.Sprintf("requires.infra.cratedb.scripts file not found: %s", f))
		}
	}
	return out
}
