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

// Language is the instruction that works on a database.
type Language string

// Languages of the databases. AnyLanguage selects all of them.
const (
	AnyLanguage Language = ""
	SQL         Language = "SQL"
	Mongo       Language = "MONGO"
	Crate       Language = "CRATE"
)

// Database is a capability with one logical database per service: the [SQL], [MONGO] or [CRATE] instructions work on it and
// a reset empties it.
type Database interface {
	Capability
	Language() Language
	// URL is the connection URL of a service's database, as the agent uses it.
	URL(service, database string) string
}

var all = map[string]Capability{
	"postgres": postgres{},
	"mysql":    mysql{},
	"mongodb":  mongodb{},
	"cratedb":  cratedb{},
	"consul":   consul{},
	"kafka":    kafka{},
	"rabbitmq": rabbitmq{},
	"sqs":      sqs{},
	"redis":    redis{},
	"s3":       s3{},
}

// Find returns a capability of Envyard by name.
func Find(name string) (Capability, bool) {
	c, ok := all[name]
	return c, ok
}

// In returns a capability that the services of a workspace can ask for: one of Envyard or of the workspace itself.
func In(lw *model.LoadedWorkspace, name string) (Capability, error) {
	if c, ok := all[name]; ok {
		return c, nil
	}
	if spec, ok := lw.Workspace.Infra[name]; ok {
		return own{name, lw.Root(), spec}, nil
	}
	return nil, model.Errorf("unknown infra capability '%s' (supported: %s; others go in 'infra' of the workspace)",
		name, strings.Join(append(Names(), model.SortedKeys(lw.Workspace.Infra)...), ", "))
}

// DatabaseOf returns the database of a language that a service requires and its logical name. A service has at most
// one of each (Validate makes sure), so instructions need not say which.
func DatabaseOf(s *model.LoadedService, lang Language) (Database, string, bool) {
	for _, name := range model.SortedKeys(s.Manifest.Requires.Infra) {
		if db, ok := all[name].(Database); ok && db.Language() == lang {
			return db, DatabaseName(s.Name, s.Manifest.Requires.Infra[name].Database), true
		}
	}
	return nil, "", false
}

// DatabaseName is the logical database of a service: the one it asks for, or its own name.
func DatabaseName(service, database string) string {
	if database != "" {
		return database
	}
	return nonIdent.ReplaceAllString(service, "_")
}

// Databases lists the capabilities with databases of a language.
func Databases(lang Language) []string {
	var out []string
	for _, name := range Names() {
		if db, ok := all[name].(Database); ok && (lang == AnyLanguage || db.Language() == lang) {
			out = append(out, name)
		}
	}
	return out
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

type mongodb struct{}

const (
	mongoHost = "mongodb"
	mongoPort = 27017
)

// mongoInit makes the server a replica set of one member (transactions and change streams need one) and succeeds
// once it takes writes.
const mongoInit = `try { if (rs.status().myState !== 1) quit(1) } catch (e) {
  rs.initiate({ _id: "rs0", members: [{ _id: 0, host: "mongodb:27017" }] }); quit(1) }`

func (mongodb) Name() string          { return "mongodb" }
func (mongodb) Language() Language    { return Mongo }
func (mongodb) OutputNames() []string { return []string{"database", "host", "port", "url"} }

func (mongodb) Outputs(service, database string) map[string]string {
	db := DatabaseName(service, database)
	return map[string]string{
		"host":     mongoHost,
		"port":     fmt.Sprint(mongoPort),
		"database": db,
		"url":      fmt.Sprintf("mongodb://%s:%d/%s?replicaSet=rs0", mongoHost, mongoPort, db),
	}
}

func (m mongodb) URL(service, database string) string { return m.Outputs(service, database)["url"] }

// Resources ignores the databases: MongoDB creates them on the first write.
func (mongodb) Resources([]string) []k8s.Object {
	c := container(mongoHost, "mongo:8.0", mongoPort, nil,
		[]string{"--replSet", "rs0", "--bind_ip_all", "--wiredTigerCacheSizeGB", "0.25"}, "768Mi")
	c["startupProbe"] = k8s.Object{
		"exec":          k8s.Object{"command": []string{"mongosh", "--quiet", "--eval", mongoInit}},
		"periodSeconds": 2, "timeoutSeconds": 15, "failureThreshold": 60,
	}
	d := k8s.Deployment(mongoHost, "infra", mongoHost, c, nil, nil)
	pod := d["spec"].(k8s.Object)["template"].(k8s.Object)["spec"].(k8s.Object)
	// the member has to reach itself by name before the Service sends traffic to it
	pod["hostAliases"] = []any{k8s.Object{"ip": "127.0.0.1", "hostnames": []string{mongoHost}}}
	return []k8s.Object{d, k8s.Service(mongoHost, "infra", mongoHost, mongoPort, mongoPort, 0)}
}

type kafka struct{}

const (
	kafkaHost = "kafka"
	kafkaPort = 9092

	// KafkaBootstrap is the in-cluster address of the Kafka capability.
	KafkaBootstrap = "kafka:9092"

	registryPort = 8081

	// SchemaRegistryURL is the in-cluster address of the Schema Registry that comes with the Kafka capability.
	SchemaRegistryURL = "http://kafka:8081"
)

func (kafka) Name() string { return "kafka" }
func (kafka) OutputNames() []string {
	return []string{"bootstrapServers", "host", "port", "schemaRegistryUrl"}
}

func (kafka) Outputs(string, string) map[string]string {
	return map[string]string{
		"bootstrapServers":  fmt.Sprintf("%s:%d", kafkaHost, kafkaPort),
		"host":              kafkaHost,
		"port":              fmt.Sprint(kafkaPort),
		"schemaRegistryUrl": SchemaRegistryURL,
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
		"--schema-registry-addr", fmt.Sprintf("0.0.0.0:%d", registryPort),
	}
	c := container(kafkaHost, "docker.redpanda.com/redpandadata/redpanda:v24.2.7", kafkaPort, nil, args, "768Mi")
	svc := k8s.Service(kafkaHost, "infra", kafkaHost, kafkaPort, kafkaPort, 0)
	spec := svc["spec"].(k8s.Object)
	spec["ports"] = append(spec["ports"].([]any),
		k8s.Object{"name": "registry", "port": registryPort, "targetPort": registryPort})
	return []k8s.Object{k8s.Deployment(kafkaHost, "infra", kafkaHost, c, nil, nil), svc}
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

type s3 struct{}

const s3Host = "s3"

// What the agent and the services use to reach the S3 capability.
const (
	S3Address   = "s3:9000"
	S3AccessKey = "envyard"
	S3SecretKey = "envyard-secret"
	S3Region    = "us-east-1"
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
		"url":       "http://" + S3Address,
		"accessKey": S3AccessKey,
		"secretKey": S3SecretKey,
		"region":    S3Region,
	}
}

// Resources run RustFS. The agent creates the buckets.
func (s3) Resources([]string) []k8s.Object {
	c := container(s3Host, "rustfs/rustfs:1.0.7", s3Port,
		map[string]string{"RUSTFS_ACCESS_KEY": S3AccessKey, "RUSTFS_SECRET_KEY": S3SecretKey}, nil, "256Mi")
	return []k8s.Object{
		k8s.Deployment(s3Host, "infra", s3Host, c, nil, nil),
		k8s.Service(s3Host, "infra", s3Host, s3Port, s3Port, 0),
	}
}
