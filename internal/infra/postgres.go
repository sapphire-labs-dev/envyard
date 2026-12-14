package infra

import (
	"fmt"
	"sort"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type postgres struct{}

const (
	pgHost     = "postgres"
	pgPort     = 5432
	pgUser     = "envyard"
	pgPassword = "envyard"
)

func (postgres) Name() string       { return "postgres" }
func (postgres) Language() Language { return SQL }

func (postgres) OutputNames() []string {
	return []string{"database", "host", "jdbcUrl", "password", "port", "url", "username"}
}

func (postgres) Outputs(service, database string) map[string]string {
	db := DatabaseName(service, database)
	return map[string]string{
		"host":     pgHost,
		"port":     fmt.Sprint(pgPort),
		"database": db,
		"username": pgUser,
		"password": pgPassword,
		"jdbcUrl":  fmt.Sprintf("jdbc:postgresql://%s:%d/%s", pgHost, pgPort, db),
		"url":      fmt.Sprintf("postgres://%s:%s@%s:%d/%s", pgUser, pgPassword, pgHost, pgPort, db),
	}
}

func (p postgres) URL(service, database string) string { return p.Outputs(service, database)["url"] }

func (postgres) Resources(databases []string) []k8s.Object {
	dbs := append([]string(nil), databases...)
	sort.Strings(dbs)
	var init strings.Builder
	for _, db := range dbs {
		fmt.Fprintf(&init, "CREATE DATABASE \"%s\";\n", db)
	}
	c := container(pgHost, "postgres:16-alpine", pgPort,
		map[string]string{"POSTGRES_USER": pgUser, "POSTGRES_PASSWORD": pgPassword}, nil, "256Mi")
	c["volumeMounts"] = []any{k8s.Object{"name": "init", "mountPath": "/docker-entrypoint-initdb.d"}}
	return []k8s.Object{
		k8s.ConfigMap("postgres-init", "infra", map[string]string{"00-databases.sql": init.String()}),
		k8s.Deployment(pgHost, "infra", pgHost, c,
			[]any{k8s.Object{"name": "init", "configMap": k8s.Object{"name": "postgres-init"}}}, nil),
		k8s.Service(pgHost, "infra", pgHost, pgPort, pgPort, 0),
	}
}

// Contents are the databases of the services.
func (postgres) Contents(services []*model.LoadedService) []string {
	return databasesOf("postgres", services)
}

// Reset empties the databases.
func (c postgres) Reset(f Flow, req *agentapi.ResetRequest) error {
	for _, db := range f.Contents {
		req.Databases = append(req.Databases, c.URL("", db))
	}
	return nil
}
