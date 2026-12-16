package scaffold

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/sapphire-labs-dev/envyard/internal/load"
)

// write makes the files of a test, by their path.
func write(t *testing.T, files map[string]string) string {
	t.Helper()
	dir := t.TempDir()
	for name, text := range files {
		if err := WriteNew(filepath.Join(dir, filepath.FromSlash(name)), text); err != nil {
			t.Fatal(err)
		}
	}
	return dir
}

func wants(t *testing.T, text string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if !strings.Contains(text, p) {
			t.Errorf("%q is not in:\n%s", p, text)
		}
	}
}

const pom = `<project>
  <parent><groupId>org.springframework.boot</groupId><artifactId>spring-boot-starter-parent</artifactId><relativePath/></parent>
  <dependencies>
    <dependency><artifactId>spring-boot-starter-web</artifactId></dependency>
    <dependency><artifactId>spring-boot-starter-actuator</artifactId></dependency>
    <dependency><groupId>org.postgresql</groupId></dependency>
    <dependency><artifactId>kafka-streams</artifactId></dependency>
    <dependency><artifactId>spring-kafka</artifactId></dependency>
    <!-- <artifactId>spring-boot-starter-data-redis</artifactId> -->
  </dependencies>
</project>`

func TestDetectSpring(t *testing.T) {
	dir := write(t, map[string]string{
		"pom.xml": pom,
		"src/main/resources/application.yml": `
spring:
  application: { name: Shop Orders }
  datasource: { url: "${DB_URL:jdbc:postgresql://localhost:5432/shop?currentSchema=a}", username: x, password: y }
  kafka: { bootstrap-servers: "${KAFKA_BROKERS:localhost:9092}" }
server: { port: 8085, servlet: { context-path: /shop } }
topics: { created: order-created }
clients:
  payments: { base-url: "http://localhost:9/api/" }
  other: { url: "${OTHER_URL:http://localhost:8}" }
---
spring: { config: { activate: { on-profile: prod } } }
server: { port: 1 }
`,
		"src/main/java/A.java": `class A {
  static final String PAID = "payment-approved";
  @Value("${topics.created}") private String created;
  @KafkaListener(groupId = "x", topics = {Topics.PAID, "${topics.refund:refund-asked}"})
  void read(String m) { kafkaTemplate.send(created, m); kafkaTemplate.send(compute(), m); }
  @KafkaListener(topics = Missing.NAME) void other(String m) {}
}`,
		"src/main/java/S.java":   "import org.apache.kafka.streams.StreamsBuilder;\nclass S { void b() { builder.<String, List<String>>stream(\"prices\").to(\"prices-by-day\"); } }",
		"api/openapi.yaml":       "openapi: 3.0.0\n",
		"api/client/stock.yaml":  "openapi: 3.0.0\n",
		"avro/OrderCreated.avsc": "{}",
	})
	r := Detect(dir, []string{"payments", "shop-orders"})
	wants(t, r.Manifest.Text(), "name: shop-orders\n", "type: jib", "port: 8085  # server.port", "health: /shop/actuator/health",
		"database: shop\n", `DB_URL: "{{jdbcUrl}}?currentSchema=a"`, `SPRING_DATASOURCE_USERNAME: "{{username}}"`,
		`KAFKA_BROKERS: "{{bootstrapServers}}"`, `COMMIT_INTERVAL_MS: "200"`,
		"- topic: payment-approved  # A.java:4", "- topic: refund-asked", "- topic: prices  #",
		"- topic: order-created  # A.java:5\n      avro: avro/OrderCreated.avsc", "- topic: prices-by-day",
		"openapi: api/openapi.yaml", "payments:\n      env:\n        CLIENTS_PAYMENTS_BASEURL: \"{{url}}/api\"", `<service>: { env: { OTHER_URL: "{{url}}" } }`)
	if strings.Contains(r.Manifest.Text(), "redis") {
		t.Error("a dependency in a comment is not one")
	}
	wants(t, strings.Join(r.Notes, "\n"), "could not be read: A.java:6", "Kafka Streams", "stock.yaml")
}

func TestDetectWorkerAndOthers(t *testing.T) {
	worker := write(t, map[string]string{"build.gradle": "plugins { id 'org.springframework.boot' }\nimplementation 'org.springframework.boot:spring-boot-starter-amqp'",
		"src/main/kotlin/A.kt": `@RabbitListener(queues = ["orders"]) fun read() {}`})
	wants(t, Detect(worker, nil).Manifest.Text(), "worker: true", "bootBuildImage --imageName={{image}}", "- rabbitmq: orders", "SPRING_RABBITMQ_HOST")
	node := write(t, map[string]string{"Dockerfile": "FROM node\nEXPOSE 3000\n"})
	r := Detect(node, nil)
	wants(t, r.Manifest.Text(), "type: dockerfile", "port: 3000")
	wants(t, strings.Join(r.Notes, "\n"), "not a Spring Boot service")
}

func TestAddToCatalog(t *testing.T) {
	for was, want := range map[string]string{
		Workspace("a"): "services:\n  orders: { path: ../orders }\n",
		"name: a\nservices:\n    # ours\n    pay: { path: p }  # x\n\n# the rest\ncluster: {}\n": "    pay: { path: p }  # x\n    orders: { path: ../orders }\n\n# the rest\ncluster: {}\n",
		"name: a\r\nservices:\r\n  pay:\r\n    path: p\r\n":                                      "    path: p\r\n  orders: { path: ../orders }\r\n",
		"name: a\n": "name: a\n\nservices:\n  orders: { path: ../orders }\n",
	} {
		got, err := AddToCatalog(was, "orders", Entry{Path: "../orders"})
		if err != nil || !strings.HasSuffix(got, want) {
			t.Errorf("%v\ngot:\n%s\nwant at the end:\n%s", err, got, want)
		}
	}
	if _, err := AddToCatalog("services: { pay: { path: p } }\n", "orders", Entry{Path: "o"}); err == nil || !strings.Contains(err.Error(), "add this line") {
		t.Errorf("a catalog in one line is for a person to change: %v", err)
	}
	if _, err := AddToCatalog("services:\n  orders: { path: p }\n", "orders", Entry{}); err == nil {
		t.Error("a service that is there already")
	}
	if got := (Entry{Path: "a", Version: "1.10"}).text(); got != `{ path: a, version: "1.10" }` {
		t.Error(got)
	}
}

func TestFromCompose(t *testing.T) {
	dir := write(t, map[string]string{
		".env": "TAG=15.4\n",
		"docker-compose.yml": `
services:
  db:
    image: postgres:${TAG}
    environment: { POSTGRES_USER: app, POSTGRES_PASSWORD: secret, POSTGRES_DB: shop }
    volumes: ["./init.sql:/docker-entrypoint-initdb.d/init.sql"]
  zookeeper: { image: "confluentinc/cp-zookeeper:7.5.0" }
  broker: { image: "confluentinc/cp-kafka:7.5.0" }
  cache: { image: "redis:latest" }
  orders:
    build: ./orders
    ports: ["8081:8080"]
    environment:
      - SPRING_DATASOURCE_URL=jdbc:postgresql://db:5432/shop
      - DB_PASSWORD=secret
      - DB_USER=app
      - KAFKA=broker:29092
      - CACHE_HOST=cache
      - CACHE_PORT=6379
      - PAYMENTS_URL=http://payments:9000/v1
      - MODE=${MODE:-fast}
    healthcheck: { test: ["CMD", "curl", "-f", "http://localhost:8080/ready"] }
    depends_on: [db, broker]
    volumes: ["./x:/x"]
  payments:
    image: ghcr.io/acme/payments:1.10
    expose: [9000]
    depends_on: { cache: { condition: service_started } }
`,
		"orders/Dockerfile": "FROM scratch\n",
	})
	c, err := FromCompose(filepath.Join(dir, "docker-compose.yml"))
	if err != nil {
		t.Fatal(err)
	}
	if len(c.Services) != 2 || c.Images["postgres"] != "postgres:15.4" || len(c.Images) != 1 {
		t.Fatalf("%d services, images %v", len(c.Services), c.Images)
	}
	orders, payments := c.Services[0], c.Services[1]
	wants(t, orders.Manifest.Text(), "port: 8080", "health: /ready", "MODE: fast", "database: shop", `SPRING_DATASOURCE_URL: "{{jdbcUrl}}"`,
		`DB_PASSWORD: "{{password}}"`, `DB_USER: "{{username}}"`, `KAFKA: "{{bootstrapServers}}"`, `CACHE_HOST: "{{host}}"`, `CACHE_PORT: "{{port}}"`,
		`PAYMENTS_URL: "{{url}}/v1"`)
	wants(t, strings.Join(orders.Notes, "\n"), "'volumes' of the compose file was not converted")
	wants(t, payments.Manifest.Text(), "repository: ghcr.io/acme/payments\n", "port: 9000", "redis: {}")
	if payments.Entry.Version != "1.10" || orders.Dir != "orders" || payments.Dir != "services/payments" {
		t.Errorf("%+v, %s, %s", payments.Entry, orders.Dir, payments.Dir)
	}
	wants(t, strings.Join(c.Notes, "\n"), "zookeeper", "Redpanda", "requires.infra.postgres.scripts")

	// what is written loads and has no errors
	text := Workspace("shop")
	for _, s := range c.Services {
		s.Entry.Path = s.Dir
		if text, err = AddToCatalog(text, s.Manifest.Name, s.Entry); err != nil {
			t.Fatal(err)
		}
		if err := WriteNew(filepath.Join(dir, s.Dir, load.ServiceManifest), s.Manifest.Text()); err != nil {
			t.Fatal(err)
		}
	}
	file := filepath.Join(dir, "envyard-workspace.yaml")
	if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
		t.Fatal(err)
	}
	lw, err := load.Workspace(file)
	if err != nil {
		t.Fatal(err)
	}
	if r := load.Validate(lw); !r.OK() {
		t.Error(r.Errors)
	}
}

func TestScalar(t *testing.T) {
	for in, want := range map[string]string{"a/b.yaml": "a/b.yaml", "8080": "8080", "true": `"true"`, "1.10": `"1.10"`, "a: b": `"a: b"`, "": `""`, "<x>&": `"<x>&"`} {
		if got := scalar(in); got != want {
			t.Errorf("%q: got %s, want %s", in, got, want)
		}
	}
	if got := text("8080"); got != `"8080"` {
		t.Error(got)
	}
}
