package infra

import (
	"fmt"
	"sort"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/agentapi"
	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

type mysql struct{}

const (
	myHost     = "mysql"
	myPort     = 3306
	myUser     = "envyard"
	myPassword = "envyard"
)

func (mysql) Name() string       { return "mysql" }
func (mysql) Language() Language { return SQL }

func (mysql) OutputNames() []string {
	return []string{"database", "host", "jdbcUrl", "password", "port", "url", "username"}
}

func (mysql) Outputs(service, database string) map[string]string {
	db := DatabaseName(service, database)
	return map[string]string{
		"host":     myHost,
		"port":     fmt.Sprint(myPort),
		"database": db,
		"username": myUser,
		"password": myPassword,
		// the driver needs allowPublicKeyRetrieval for MySQL 8 passwords without TLS
		"jdbcUrl": fmt.Sprintf("jdbc:mysql://%s:%d/%s?allowPublicKeyRetrieval=true&useSSL=false", myHost, myPort, db),
		"url":     fmt.Sprintf("mysql://%s:%s@%s:%d/%s", myUser, myPassword, myHost, myPort, db),
	}
}

func (m mysql) URL(service, database string) string { return m.Outputs(service, database)["url"] }

func (mysql) Resources(databases []string) []k8s.Object {
	dbs := append([]string(nil), databases...)
	sort.Strings(dbs)
	var init strings.Builder
	for _, db := range dbs {
		fmt.Fprintf(&init, "CREATE DATABASE `%s`;\n", db)
	}
	fmt.Fprintf(&init, "GRANT ALL PRIVILEGES ON *.* TO '%s'@'%%';\n", myUser)
	// While it runs the init scripts MySQL does not listen on TCP, so the probe waits for them.
	c := container(myHost, "mysql:8.4", myPort,
		map[string]string{"MYSQL_USER": myUser, "MYSQL_PASSWORD": myPassword, "MYSQL_ROOT_PASSWORD": myPassword},
		[]string{"--performance-schema=OFF", "--skip-log-bin", "--innodb-buffer-pool-size=64M"}, "768Mi")
	c["volumeMounts"] = []any{k8s.Object{"name": "init", "mountPath": "/docker-entrypoint-initdb.d"}}
	return []k8s.Object{
		k8s.ConfigMap("mysql-init", "infra", map[string]string{"00-databases.sql": init.String()}),
		k8s.Deployment(myHost, "infra", myHost, c,
			[]any{k8s.Object{"name": "init", "configMap": k8s.Object{"name": "mysql-init"}}}, nil),
		k8s.Service(myHost, "infra", myHost, myPort, myPort, 0),
	}
}

// Contents are the databases of the services.
func (mysql) Contents(services []*model.LoadedService) []string {
	return databasesOf("mysql", services)
}

// Reset empties the databases.
func (c mysql) Reset(f Flow, req *agentapi.ResetRequest) error {
	for _, db := range f.Contents {
		req.Databases = append(req.Databases, c.URL("", db))
	}
	return nil
}
