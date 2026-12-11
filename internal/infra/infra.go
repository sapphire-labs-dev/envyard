// Package infra holds the built-in infrastructure capabilities and the {{output}} templates.
package infra

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/sapphire-labs-dev/envyard/internal/k8s"
	"github.com/sapphire-labs-dev/envyard/internal/model"
)

var templateVar = regexp.MustCompile(`\{\{\s*([A-Za-z0-9_]+)\s*}}`)

// TemplateKeys lists the {{keys}} used in a template.
func TemplateKeys(tpl string) []string {
	var keys []string
	for _, m := range templateVar.FindAllStringSubmatch(tpl, -1) {
		keys = append(keys, m[1])
	}
	return keys
}

// Render substitutes {{keys}}; where describes the template for error messages.
func Render(tpl string, values map[string]string, where string) (string, error) {
	var missing string
	out := templateVar.ReplaceAllStringFunc(tpl, func(s string) string {
		key := templateVar.FindStringSubmatch(s)[1]
		v, ok := values[key]
		if !ok && missing == "" {
			missing = key
		}
		return v
	})
	if missing != "" {
		return "", model.Errorf("%s: unknown output '{{%s}}'. Available: %s",
			where, missing, strings.Join(model.SortedKeys(values), ", "))
	}
	return out, nil
}

// Capability is a piece of ephemeral infrastructure.
type Capability interface {
	Name() string
	// OutputNames are the keys usable in env templates.
	OutputNames() []string
	// Outputs are the template values for one consumer; database may be "".
	Outputs(service, database string) map[string]string
	// Resources are the Kubernetes objects to run it; databases are the logical DBs requested.
	Resources(databases []string) []k8s.Object
}

var all = map[string]Capability{
	"postgres": postgres{},
	"kafka":    kafka{},
	"redis":    redis{},
}

// Find returns a capability by name.
func Find(name string) (Capability, bool) {
	c, ok := all[name]
	return c, ok
}

// Get returns a capability or a user-facing error.
func Get(name string) (Capability, error) {
	if c, ok := all[name]; ok {
		return c, nil
	}
	return nil, model.Errorf("unknown infra capability '%s'. Supported: %s", name, strings.Join(Names(), ", "))
}

// Names lists the supported capabilities.
func Names() []string { return model.SortedKeys(all) }

// ServiceOutputNames are the keys available for requires.services.<x>.env templates.
var ServiceOutputNames = []string{"host", "port", "url"}

// ServiceOutputs are the template values for a service dependency (same whether real or mocked).
func ServiceOutputs(name string, port int) map[string]string {
	return map[string]string{
		"url":  fmt.Sprintf("http://%s:%d", name, port),
		"host": name,
		"port": fmt.Sprint(port),
	}
}

func container(name, image string, port int, env map[string]string, args []string, memory string) k8s.Object {
	c := k8s.Object{
		"name":            name,
		"image":           image,
		"imagePullPolicy": "IfNotPresent",
		"ports":           []any{k8s.Object{"containerPort": port}},
		"readinessProbe":  k8s.Object{"tcpSocket": k8s.Object{"port": port}, "periodSeconds": 3},
		"resources":       k8s.Resources(memory, ""),
	}
	if len(args) > 0 {
		c["args"] = args
	}
	if len(env) > 0 {
		c["env"] = k8s.EnvList(env)
	}
	return c
}

type postgres struct{}

const (
	pgHost     = "postgres"
	pgPort     = 5432
	pgUser     = "envyard"
	pgPassword = "envyard"
)

var nonIdent = regexp.MustCompile(`[^A-Za-z0-9_]`)

func (postgres) Name() string { return "postgres" }

func (postgres) OutputNames() []string {
	return []string{"database", "host", "jdbcUrl", "password", "port", "url", "username"}
}

func (postgres) Outputs(service, database string) map[string]string {
	db := database
	if db == "" {
		db = nonIdent.ReplaceAllString(service, "_")
	}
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

type kafka struct{}

const (
	kafkaHost = "kafka"
	kafkaPort = 9092

	// KafkaBootstrap is the in-cluster address of the Kafka capability.
	KafkaBootstrap = "kafka:9092"
)

func (kafka) Name() string          { return "kafka" }
func (kafka) OutputNames() []string { return []string{"bootstrapServers", "host", "port"} }

func (kafka) Outputs(string, string) map[string]string {
	return map[string]string{
		"bootstrapServers": fmt.Sprintf("%s:%d", kafkaHost, kafkaPort),
		"host":             kafkaHost,
		"port":             fmt.Sprint(kafkaPort),
	}
}

func (kafka) Resources([]string) []k8s.Object {
	args := []string{
		"redpanda", "start",
		"--mode", "dev-container",
		"--smp", "1",
		"--memory", "512M",
		"--kafka-addr", fmt.Sprintf("PLAINTEXT://0.0.0.0:%d", kafkaPort),
		"--advertise-kafka-addr", fmt.Sprintf("PLAINTEXT://%s:%d", kafkaHost, kafkaPort),
	}
	c := container(kafkaHost, "docker.redpanda.com/redpandadata/redpanda:v24.2.7", kafkaPort, nil, args, "768Mi")
	return []k8s.Object{
		k8s.Deployment(kafkaHost, "infra", kafkaHost, c, nil, nil),
		k8s.Service(kafkaHost, "infra", kafkaHost, kafkaPort, kafkaPort, 0),
	}
}

type redis struct{}

const (
	redisHost = "redis"

	// RedisAddress is the in-cluster host:port of the Redis capability.
	RedisAddress = "redis:6379"
	redisPort    = 6379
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
