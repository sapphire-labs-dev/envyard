package infra

import (
	"fmt"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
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

type consul struct{}

const (
	// ConsulHost is where the services find Consul, and ConsulPort its HTTP API.
	ConsulHost = "consul"
	ConsulPort = 8500
)

func (consul) Name() string          { return "consul" }
func (consul) OutputNames() []string { return []string{"host", "port", "url"} }

func (consul) Outputs(string, string) map[string]string {
	return map[string]string{
		"host": ConsulHost,
		"port": fmt.Sprint(ConsulPort),
		"url":  fmt.Sprintf("http://%s:%d", ConsulHost, ConsulPort),
	}
}

func (consul) Resources([]string) []k8s.Object {
	c := container(ConsulHost, "hashicorp/consul:2.1.1", ConsulPort, nil, []string{"agent", "-dev", "-client=0.0.0.0"}, "192Mi")
	c["readinessProbe"] = k8s.Object{"httpGet": k8s.Object{"path": "/v1/status/leader", "port": ConsulPort}, "periodSeconds": 2}
	return []k8s.Object{
		k8s.Deployment(ConsulHost, "infra", ConsulHost, c, nil, nil),
		k8s.Service(ConsulHost, "infra", ConsulHost, ConsulPort, ConsulPort, 0),
	}
}
