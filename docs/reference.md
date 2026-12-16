# Envyard reference

- [Starting a workspace](#starting-a-workspace) (`envyard init`, `envyard add service`)
- [Workspace manifest](#workspace-manifest) (`envyard-workspace.yaml`)
- [Service manifest](#service-manifest) (`envyard.yaml`)
- [The `.flowyard` format](#the-flowyard-format)
- [How a flow is planned](#how-a-flow-is-planned)
- [What `check` verifies](#what-check-verifies)
- [Mocks](#mocks)
- [Infrastructure](#infrastructure)
- [How scenarios are observed](#how-scenarios-are-observed)
- [History, bug reports and coverage](#history-bug-reports-and-coverage)
- [A server for several teams](#a-server-for-several-teams)

## Starting a workspace

```bash
envyard init                                  # an empty envyard-workspace.yaml
envyard init --from docker-compose.yml        # or one made from a compose file
envyard add service ../orders                 # writes its envyard.yaml and its line in the workspace
envyard add service https://github.com/acme/payments.git --git-ref main
envyard add service --image ghcr.io/acme/inventory:1.4.2 --port 8080
envyard add service --external supplier-api.yaml --name supplier    # of somebody else: always a mock
```

What is written is a first version to read and correct. Each value has a comment with where it was found, and what was not
found is a `TODO`. No file that exists is changed, except the list of services of the workspace.

| In the folder of a service | `add service` finds |
|---|---|
| Spring Boot (`pom.xml` or `build.gradle`, and the `application` files of every profile) | name, build, port, health check, databases, brokers and Redis with their variables, the services that it calls (by the properties with an address) |
| `@KafkaListener`, `@RabbitListener`, `@SqsListener`, `KafkaTemplate.send` and Kafka Streams | the topics and queues; those whose name is not a text, a constant or a property are listed with file and line |
| OpenAPI, AsyncAPI and `.avsc` files | the contracts, and which topic each one is of |
| a `Dockerfile`, in any other language | build and port. What it requires is written by hand |

- `--name`, `--port`, `--health`, `--worker` and `--repository` say what you know better.
- A git repository without an `envyard.yaml` cannot be changed from here: its manifest and copies of its contracts go to
  `services/<name>` of the workspace, and it runs its published image.
- From a compose file: databases, brokers and caches become infrastructure, the variables with their address or their
  password become outputs, zookeeper and the tools with a UI are left out, and what was not converted (`volumes`,
  `command`, scripts of the database...) is listed.

## Workspace manifest

The catalog of services, usually in a platform repository.

```yaml
apiVersion: envyard.io/v1alpha1
kind: Workspace
name: acme

cluster:
  name: envyard           # kind cluster name (this is the default)
  namespace: envyard      # of the flow, inside the cluster (this is the default)
  hostPort: 30080         # host port of the flow's entrypoint, for manual calls; default: the first free one from 30080

defaults:
  imageTag: latest        # tag of published images without a version (this is the default)

registry:
  local: true             # run a local registry that kind uses as a mirror (see below)
  port: 5001              # where it listens; default: the first free one from 5001

services:                 # name -> where its envyard.yaml lives
  gateway:  { path: services/gateway }                       # folder, relative to this file
  orders:   { repo: git@github.com:acme/orders.git }         # git repository, default branch
  payments: { repo: https://github.com/acme/pay.git, ref: release-3, dir: services/payments, version: 3.1.0 }
```

- `path`: a folder relative to the workspace file.
- `repo` (with optional `ref` and `dir`): Envyard clones it into `.envyard/repos/`, with a folder for each
  service and `ref`, fetching once per run (offline, it uses the cached clone with a warning), and checks out `ref`: a
  branch, a tag or a commit; the default is the remote's default branch. `dir` is the service folder inside the
  repository (monorepos). The manifest, the contracts and, with `--local`, the build all come from
  that checkout.
- `version`: the tag of the published image to run, e.g. `1.4.2` or `6.0.1-SNAPSHOT`. `ref` chooses the manifest and the
  contracts and `version` the image; Envyard assumes they match, so change them together. A `--local` build ignores it.
- `--ref service=ref`, on any command, reads a git service at another ref. Run with `check`, it tells
  you before deploying anything whether another team's branch breaks your scenarios.
- `--local service=folder` reads a service from a folder, such as your working copy with uncommitted
  changes, and builds it from there.

- The files that the manifest of a git service names have to be in its repository.

Flows are not listed in the workspace: they come from the `@flow('name')` of the `.flowyard` files.

### Topics of other systems

A Kafka topic that no service of the workspace publishes, with the contract of its messages:

```yaml
# envyard-workspace.yaml
topics:
  price-changed:
    asyncapi: topics/prices.yaml      # or avro, or proto and message; channel and registry as in provides.events
```

The files are relative to the workspace. `check` validates what the scenarios publish there, and the topic is no longer
reported as unknown.

### The cluster and kubectl

Envyard has a kubeconfig of its own, with its cluster only, in the folder of the user's cache (`envyard/kube`). Your
kubeconfig and your current context are neither read nor changed. To look inside the cluster:

```bash
envyard kubectl get pods
envyard kubectl logs -f deployment/orders
```

`envyard kubectl` works in the namespace of the flow, and refuses the options that lead to another cluster.

**Podman** is meant to work in place of Docker when it answers to the `docker` command (`podman-docker`). kind chooses it by
itself, or with `KIND_EXPERIMENTAL_PROVIDER=podman`. The logins of `podman login` are read too.

### Contracts outside the services

A contract is a file in the service's repository or, if the company keeps contracts somewhere else, `contract:<id>`, in
any of `openapi`, `asyncapi`, `avro` and `proto`. The workspace says once how to get one:

```yaml
# envyard-workspace.yaml
contracts:
  fetch: curl -sS -f -o {{file}} "https://schemas.acme.com/subjects/{{id}}/versions/latest/schema"
```
```yaml
# envyard.yaml of payments
provides:
  http: { openapi: contract:payments-api }
  events:
    - topic: payment-approved
      avro: contract:payment-approved-value
```

Envyard knows contract formats, not the products that store them: `fetch` is any command that writes the contract `{{id}}`
to `{{file}}` (curl, `gh`, a script...). It runs with the shell of your system, in the folder of the workspace.

- It runs once per contract, only for those that the scenarios, the mocks or the topics of the flow need. Envyard never
  asks for a list or a folder of contracts.
- One run fetches at most 200 contracts of up to 5 MB each; `contracts.limit` changes the 200.
- Without network, the last copy is used, with a warning. Make the command fail when there is no contract (`curl -f`).
- Passwords go in environment variables or in a script, not in the workspace.
- The id may have letters, digits and `. _ / : @ = + -`; a version can be part of it.
- What a contract imports is fetched too, one `fetch` for each file it cites. See below for the ids.

### Contracts that import others

| Format | Example | Inside the service | With `contract:`, the id is |
|---|---|---|---|
| OpenAPI, AsyncAPI | `$ref: "../common/money.yaml"` | the path, relative to the file | the same path, relative to the id of the contract |
| Protobuf | `import "acme/common/money.proto"` | looked for from the folder of the file upwards | the import path |
| Avro | `"type": "acme.common.Money"` | any `.avsc` of the service that defines the type | the full name of the type |

Protobuf and Avro imports that are not in the service are also fetched, if the workspace has `contracts.fetch`. A `$ref`
to a URL is refused. Imported `.proto` files are registered in the Schema Registry under their import path; Avro types
become part of the schema that uses them.

Workspaces without `contracts:` and contracts inside the services work as always, and both can be mixed.

### Published images and the local registry

A real service that is not built with `--local` runs its published image,
`image.repository:<tag>`. The tag is, in this order: `--tag service=tag`, `--tag tag` (all of them), the `version` of
the service in the workspace, `defaults.imageTag`, `latest`. You only build what
you are changing; everything else comes from the other teams' CI.

- Envyard never pushes images: publishing is up to each team's CI.
- With `registry.local: true`, Envyard runs a `registry:2` container (`kind-registry`) on
  `localhost:5001` and configures the kind nodes to use it as a **mirror** of the catalog's image
  hosts (e.g. `ghcr.io`). Manifests keep saying `ghcr.io/acme/orders`; to play the role of the CI,
  `docker push localhost:5001/acme/orders:<tag>`. When the mirror does not have an image, the node falls back to
  the real host.
- Before deploying, Envyard checks that every published image exists and that you can read it, and otherwise says
  what to do (`docker login`, `--tag` or `--local`).
- Published images are pulled on every rollout, and a tag that moved (`main`, `pr-42`) starts the service again. Local
  builds are loaded straight into the nodes, and restart only the services whose image changed.
- A service has one pod, and the old one stops before the new one starts: the two do not have to fit.

### Private registries

In a company setup, remove `registry.local` and log in to the registry as usual (`docker login ghcr.io`, the ECR
helper...). There is nothing to configure in Envyard: on every deploy it reads the login docker has on this machine and
puts it in the kind cluster, as the pull secret `envyard-registries`.

- Only the logins of the registries that the flow pulls from are used, and only the kind cluster gets them.
- They are never written to the generated manifests, the logs or the reports. They stay in the cluster until
  `envyard down`; after a `docker logout`, the next deploy that pulls images removes them.
- Many registries answer "denied" both for a missing login and for an image that does not exist: check the tag too.
- Base images of your builds use docker's own login. The images of mocks are public, and so are those of the
  infrastructure unless you [choose others](#another-version-of-the-infrastructure).

### Another version of the infrastructure

Envyard chooses the images of its [infrastructure](#infrastructure). To run the version that you have in production, one
with extensions, or the copy in your company's registry:

```yaml
# envyard-workspace.yaml
infra:
  postgres: { image: pgvector/pgvector:pg14, memory: 512Mi }
  redis:    { image: registry.acme.com/mirror/redis:6.2-alpine }
```

- Only `image` and `memory` can be changed, both optional. It is the same for every flow of the workspace.
- It must be the same product: `s3` is RustFS and `sqs` is ElasticMQ, and they are started as such. `mongodb` needs
  version 5.0 or later. There are two exceptions, which Envyard knows by the name of the image:
  - `kafka` is Redpanda, or Kafka itself with an image of Apache (`apache/kafka:3.9.1`) or Confluent (`cp-kafka`). A
    Schema Registry runs next to it, and `{{schemaRegistryUrl}}` is its address;
  - `mysql` is MySQL, or MariaDB with a `mariadb` image. Then `{{jdbcUrl}}` is `jdbc:mariadb://...`.
- Private images are pulled with your docker login, like those of the services.

### Infrastructure of your own

What Envyard does not have (see [Infrastructure](#infrastructure)) can be any image with a port:

```yaml
# envyard-workspace.yaml
infra:
  keycloak:
    image: quay.io/keycloak/keycloak:26.0
    port: 8080
    morePorts: [9000]                          # optional
    args: [start-dev, --import-realm]          # optional
    env: { KC_HEALTH_ENABLED: "true" }         # optional
    health: /realms/acme                       # optional HTTP path; default: the port takes connections
    memory: 768Mi                              # default 512Mi
    files:                                     # path in the container -> text file, relative to this one; up to 900 KB
      /opt/keycloak/data/import/acme.json: infra/acme-realm.json
```
```yaml
# envyard.yaml of a service
requires:
  infra:
    keycloak:
      env: { ISSUER_URL: "{{url}}/realms/acme" }   # {{host}}, {{port}} and {{url}} (http://host:port)
```

- It runs only in the flows with a service that requires it, and it is ready before the services start.
- `@reset` does not clean it: Envyard does not know how. It starts empty in each flow.
- Private images are pulled with your docker login, like those of the services.

### Secrets

Anything that should not be in a repository is written as `{{secret.NAME}}` and read from your machine:

```yaml
env:
  PARTNER_AUTH: "Bearer {{secret.PARTNER_TOKEN}}"
```
```
When [HTTP] POST /orders inputs [orders] headers { "Authorization": "Bearer {{secret.MY_TOKEN}}" } with { "id": 1 }
```

- The value is the environment variable `NAME` or, without one, the line `NAME=value` of `.envyard/secrets.env` in your
  home folder. If a secret of the flow is missing, the flow does not start and the error says which.
- They work in every `env`, in the `kv` of Consul, and in the headers, JSON, paths, SQL and filters of the scenarios.
- They go to the kind cluster as a Kubernetes Secret, until the next flow or `envyard down`. The manifests that Envyard
  writes have only a reference to it.
- In the output, the reports and the saved logs the value is shown as `(secret NAME)`, also inside JSON, URLs or base64.
  Other transformations, such as a hash or a token made from it, are not recognized. `kubectl` shows everything.
- A value has at least 4 characters. Use credentials for tests, not those of production.

## Service manifest

`envyard.yaml` at the root of each service.

```yaml
apiVersion: envyard.io/v1alpha1
kind: Service
name: payments

image:
  repository: ghcr.io/acme/payments    # published image
  build:
    type: jib                           # jib | dockerfile | command
    # dockerfile: Dockerfile            # (dockerfile)
    # context: .                        # (dockerfile)
    # command: "make image IMAGE={{image}}"   # (command)

port: 8080
health: /actuator/health                # HTTP readiness probe (optional; default: the port takes connections)
# healthPort: 8081                      # the port of the probe, when it is not `port` (e.g. Spring's management.server.port)
# morePorts: [9090]                     # others that services call, e.g. gRPC (see Other ports)
# worker: true                          # no HTTP port at all (see Workers); replaces all the ports and health
# metrics: { path: /metrics, port: 9090 } # for [METRICS]; the default path is this one, and the default port the main one
resources: { memory: 512Mi, cpu: 500m } # limits; half of the memory and 50m of CPU are reserved

env:                                    # static environment variables
  JAVA_TOOL_OPTIONS: "-XX:MaxRAMPercentage=75"

files:                                  # path in the container -> text file, relative to this one; up to 900 KB in all
  /etc/payments/config.yaml: config/envyard.yaml

provides:
  http:
    openapi: api/openapi.yaml           # validates scenarios and generates a mock (Prism)
  events:                               # topics THIS service publishes
    - topic: payment-processed
      asyncapi: api/asyncapi.yaml       # validates the messages of the scenarios (or avro / proto: see Avro and Protobuf messages)

consumes:                               # topics THIS service reads
  - topic: refund-requested
    partitions: 3                       # default 1

requires:
  infra:
    redis:
      env:
        SPRING_DATA_REDIS_HOST: "{{host}}"
    kafka:
      env:
        SPRING_KAFKA_BOOTSTRAP_SERVERS: "{{bootstrapServers}}"
  services:
    ledger:
      env:
        LEDGER_BASE_URL: "{{url}}"

mock:
  wiremock: mocks/wiremock              # folder of WireMock: mappings/ and __files/, or only the mappings; it wins over the OpenAPI mock
```

Any language works: you say which environment variable receives which value.

The name of a service is also its host in the cluster: up to 50 lowercase letters, digits and `-`. It cannot be the name of
an infrastructure (`kafka`, `redis`...) or end with `-proxy`, `-real` or `-mock`. A field that does not exist is an
error, in this file and in the workspace, so a typo does not go unnoticed.

### Configuration files

`files` puts text files in the container, for services that do not read their settings from environment variables. A file
may have `{{infra.<name>.<output>}}`, `{{services.<name>.<output>}}` and `{{secret.NAME}}`, with the
[outputs](#template-outputs) of what the service requires:

```json
{ "database": "{{infra.postgres.url}}", "supplier": "{{services.supplier.url}}" }
```

See [examples/catalog](../examples/catalog).

### Services of somebody else

The API of another company, or of a team that is not in the workspace, has a manifest with `kind: External`. It never runs
for real, so it has no image: only a `port` and where its mock comes from.

```yaml
apiVersion: envyard.io/v1alpha1
kind: External
name: supplier
port: 8080
provides:
  http: { openapi: api/openapi.yaml }
mock: { wiremock: wiremock }
```

Scenarios can mock it, make it fail and check the calls that it gets, but not call it.

### Other ports

`port` is the HTTP port that the scenarios see: Envyard records its requests, and the mock of the service has it. A
service may have others:

```yaml
port: 8080
health: /actuator/health
healthPort: 8081      # only for the probe
morePorts: [9090]     # other services reach it at <service>:9090
```

- `morePorts` go through byte by byte, so gRPC or any other protocol works. Nothing is recorded, so the scenarios cannot
  check what passes there.
- A mock has only `port`. A service that calls another one by gRPC needs the real one (`--with <service>`).
- For the address, use `{{host}}` of `requires.services`: `PRICES_GRPC: "{{host}}:9090"`.

### Protobuf over HTTP

An endpoint whose bodies are Protobuf, with the file and the message of each one:

```yaml
provides:
  http:
    openapi: api/openapi.yaml           # optional, for the other endpoints
    protobuf:
      - { operation: "GET /stock/{sku}", proto: proto/stock.proto, response: Stock }
      - { operation: "POST /stock", proto: proto/stock.proto, request: StockChange }
```

The scenarios write JSON, as in [Protobuf messages](#avro-and-protobuf-messages): `check` validates it, and Envyard encodes
what it sends and what a `Mock` answers, and decodes what it sees. Answers of 400 or more are not taken for Protobuf.
See [examples/shop](../examples/shop).

### Workers

A service that only reads and writes messages may have no HTTP port. Say so with `worker: true`, instead of
`port` and `health`: Envyard does not probe it (it is ready after staying up for 5s) and puts no proxy in
front of it. A worker cannot be called, mocked or listed in `requires.services`; its messages are checked
as usual. See [examples/request-reply](../examples/request-reply).

### Consumers

Declaring what a service `consumes` (it needs `kafka` in `requires.infra`) makes Envyard:

- create the topic, with its `partitions`, before the services start. Services that consume the same topic must
  agree on the number. An existing topic gets the partitions it lacks; it cannot lose any;
- wait, before the scenarios, until the service is reading it. A service is ready for Kubernetes
  seconds before that, and one that starts at the latest offset would lose the first messages. After 2 minutes it
  goes on with a warning: a service that reads without a consumer group cannot be seen;
- take out of the consumer groups the members whose pod is gone. Kafka Streams does not say that it leaves, and its
  partitions would wait 45 s for it;
- warn when planning if nothing in the flow publishes the topic: Kafka dependencies are not in
  `requires.services`, so the publisher has to be added (`--with`, or a `Then` about it).

**Kafka Streams** commits what it read every 30 s, and a scenario cannot know before that that it has nothing more to do.
Make it commit sooner, only here:

```yaml
env:
  SPRING_KAFKA_STREAMS_PROPERTIES_COMMIT_INTERVAL_MS: "200"     # with @EnableKafkaStreams
```

Without it every `@reset` waits for the commit (up to 45 s), and each `Then not` watches for the whole `@settle`. Envyard says
so under the scenario when it happens.

### Avro and Protobuf messages

For Avro or Protobuf with a Schema Registry (Confluent's wire format), declare the schema instead of an AsyncAPI, and give
the service the registry that comes with `kafka`:

```yaml
provides:
  events:
    - topic: payment-approved
      avro: avro/payment-approved.avsc
    - topic: receipt-issued
      proto: proto/receipts.proto
      message: ReceiptIssued          # default: the first message of the file
requires:
  infra:
    kafka:
      env:
        SPRING_KAFKA_BOOTSTRAP_SERVERS: "{{bootstrapServers}}"
        SPRING_KAFKA_PROPERTIES_SCHEMA_REGISTRY_URL: "{{schemaRegistryUrl}}"
```

Before the services start, Envyard registers the schemas of the topics of the flow as `<topic>-value`, for services that
expect to find them there (`auto.register.schemas: false`; Java ones usually need `use.latest.version: true` too).

Scenarios stay in JSON. `check` validates them against the schema, and Envyard encodes what it publishes and decodes what it reads with the schema each message says it has. In Avro:

- decimals are numbers (`39.80`), `timestamp-*` is RFC 3339 (`"2026-12-12T10:00:00Z"`), `date` is `"2026-12-12"`;
- unions have no wrapper: `"note": "x"`, not `"note": { "string": "x" }`;
- fields with a default may be left out of what Envyard publishes;
- bytes that are not text are `base64:<data>`.

In Protobuf, the JSON is its [standard mapping](https://protobuf.dev/programming-guides/json/):

- names are in lowerCamelCase (`payment_id` is `"paymentId"`), enums go by name, `Timestamp` is RFC 3339, bytes are
  base64;
- 64-bit integers are numbers, not strings;
- fields that were not sent show up with their zero value (`0`, `""`, `[]`); `optional` ones and messages are `null`.

JSON Schema messages are read too. Schemas may [import others](#contracts-that-import-others).

With `registry: false`, the messages of a topic are plain Avro or Protobuf, without a Schema Registry. They do not say
their schema, so Envyard reads them with the one declared here:

```yaml
    - topic: print-job
      proto: proto/printing.proto
      message: PrintJob
      registry: false
```

See [examples/ledger](../examples/ledger).

### S3 buckets

```yaml
requires:
  infra:
    s3:
      buckets: [review-files]         # created before the services start
      env:
        AWS_ENDPOINT_URL_S3: "{{url}}"
        AWS_REGION: "{{region}}"
        AWS_ACCESS_KEY_ID: "{{accessKey}}"
        AWS_SECRET_ACCESS_KEY: "{{secretKey}}"
```

Recent AWS SDKs read these variables. The client has to use **path-style** addresses (`forcePathStyle`,
`pathStyleAccessEnabled`...), because `<bucket>.s3` is not a host in the cluster. Services that declare the same bucket
share it. See [examples/reviews](../examples/reviews).

### RabbitMQ and SQS

Both are declared like topics, with `rabbitmq:` or `sqs:` instead of `topic:`:

```yaml
provides:
  events:
    - rabbitmq: orders/order.created  # exchange/routing key (* is any text), or a queue of the default exchange
      asyncapi: api/asyncapi.yaml     # the channel is the routing key or the queue...
    - sqs: labels.fifo
      asyncapi: api/asyncapi.yaml
      channel: labels                 # ...unless you give its name
consumes:
  - rabbitmq: shipping-orders         # the queue
    from: orders/order.created        # optional, for the map: what is bound to it
  - sqs: labels-printed
requires:
  infra:
    rabbitmq:
      definitions: rabbitmq.json      # optional
      env: { AMQP_URL: "{{url}}" }
    sqs:
      env:
        AWS_ENDPOINT_URL_SQS: "{{url}}"
        AWS_REGION: "{{region}}"
        AWS_ACCESS_KEY_ID: "{{accessKey}}"
        AWS_SECRET_ACCESS_KEY: "{{secretKey}}"
        LABELS_QUEUE: "{{queuesUrl}}/labels-printed"
```

- Envyard sees the messages when they are published. It takes none from the queues, and it knows which service sent each.
- **RabbitMQ**: services usually create their exchanges and queues. If something else does it in production, export that
  with `rabbitmqctl export_definitions` and put the file in `definitions`: Envyard creates its exchanges, queues and
  bindings (not users or policies) in the virtual host `/`, the only one supported. Before the scenarios it waits until
  someone reads the queues in `consumes`.
- The map of `envyard ui` links an exchange to the queues that get its messages, from the bindings of the definitions
  files. For a queue that the service binds in its code, say it with `from`; nothing else uses it.
- **SQS**: the queues in `provides`, `consumes` and the scenarios are created, with the default attributes; those that end
  with `.fifo` are FIFO. Only SQS is there, not SNS.
- Messages are JSON. What the broker moves by itself, such as dead letters, is not something a service published, so a
  `Then` does not see it.

See [examples/shipping](../examples/shipping).

### CrateDB

```yaml
requires:
  infra:
    cratedb:
      scripts: [crate.sql]            # optional: run before the service starts
      env:
        CRATE_URL: "{{jdbcUrl}}"      # or {{url}}, or {{httpUrl}} for the HTTP clients
        CRATE_USER: "{{username}}"
```

- Each service has its own schema, with its name (or `database: <name>`): the tables that do not say their schema are
  there. A service may have CrateDB and a SQL database; the scenarios use `[CRATE]` for one and `[SQL]` for the other.
- CrateDB shows what was written only after a refresh. Envyard refreshes the tables before each query and after each
  `executes`, so the scenarios need not do it. A service that reads what it has just written still does.

### Consul

```yaml
provides:
  consul: devices-api                 # its name in Consul; default: the name of the service
  # consul: { name: devices-api, tags: [v2, eu] }   # with the tags that others filter by
requires:
  infra:
    consul:
      kvFile: consul.json             # optional: what "consul kv export" writes
      kv:                             # optional; these win over those of the file
        config/readings/readings.limit: "30"
      env:
        SPRING_CLOUD_CONSUL_HOST: "{{host}}"
        SPRING_CLOUD_CONSUL_PORT: "{{port}}"
  services:
    devices: {}                       # no env: its address comes from Consul
```

- The keys are there before the services start. The services share them, so two services cannot give one key two values.
- Every service of the flow, real or mock, can be found in Consul at its recording proxy, so the scenarios see the calls
  and a `Mock` works. A service that registers itself does it with the address of its pod: Envyard changes that address
  to the one of its proxy, and keeps its tags, metadata and health checks. Another port of the same pod is left as it is.
- Declare in `requires.services` who a service calls, also when it finds them in Consul: that is how Envyard knows what
  to run or mock.
- There is one Consul agent in development mode, without ACLs or TLS. Only its HTTP API is there: no DNS, gRPC or
  service mesh.

See [examples/sensors](../examples/sensors) and, with a `kvFile`, [examples/fleet](../examples/fleet).

### Template outputs

| Dependency | Outputs |
|---|---|
| `services.<x>` | `url` (`http://x:port`), `host`, `port` |
| `infra.postgres` | `host`, `port`, `database`, `username`, `password`, `jdbcUrl`, `url` (`postgres://...`) |
| `infra.mysql` | the same; `jdbcUrl` is `jdbc:mysql://...`, `url` is `mysql://...` |
| `infra.mongodb` | `host`, `port`, `database`, `url` (`mongodb://host:port/database?replicaSet=rs0`) |
| `infra.cratedb` | `host`, `port` (PostgreSQL protocol), `httpPort`, `schema`, `username`, `password` (empty), `jdbcUrl` (`jdbc:postgresql://...`), `url` (`postgres://...`), `httpUrl` (`http://...`) |
| `infra.consul` | `host`, `port`, `url` (`http://...`) |
| `infra.kafka` | `bootstrapServers`, `host`, `port`, `schemaRegistryUrl` (`http://...`) |
| `infra.rabbitmq` | `url` (`amqp://...`), `host`, `port`, `username`, `password`, `vhost` |
| `infra.sqs` | `url` (`http://sqs:9324`), `queuesUrl` (`{{queuesUrl}}/name` is the URL of a queue), `host`, `port`, `accessKey`, `secretKey`, `region` |
| `infra.s3` | `url` (`http://s3:9000`), `host`, `port`, `accessKey`, `secretKey`, `region` |
| `infra.redis` | `host`, `port`, `url` (`redis://...`) |

A template with an unknown output is a validation error. `requires.infra.postgres`,
`mysql`, `mongodb` and `cratedb` also accept `database: <name>` (default: the service name). A service has at most one
SQL database, so `[SQL]` instructions do not say which; it may have MongoDB and CrateDB as well.

## The `.flowyard` format

### Example

```
# A -> B -> C over HTTP, and C publishes to D over Kafka, with D out of the flow.
@flow('checkout')
@timeout('15s')

Before Flow:
  [HTTP] PUT /inventory/SKU-1 inputs [inventory] with { "available": 10, "unitPrice": 19.90 }

Scenario: approved order
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1", "quantity": 2 }
  Then [gateway] [HTTP] POST /orders inputs [orders] with { "sku": "SKU-1", "quantity": 2 }
  Then [orders] [HTTP] POST /payments inputs [payments] with {
    "orderRef": "SKU-1",
    "amount": 39.80
  }
  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) with { "status": "APPROVED", "paymentId": "*" }
  Then [gateway] [HTTP] responds 200 with { "order": { "status": "CONFIRMED" } }
```

### Structure

```
file      := line*
tags      := "@flow('name')" (required, one per file) | "@timeout('15s')" | "@settle('2s')" | "@reset" | "@reset('flow')"
hook      := ("Before Flow:" | "Before Scenario:") followed by indented actions, Wait until, Mock and Fault lines
scenario  := [scenario tags] "Scenario:" name stage+ ["Examples:" table]
stage     := (Mock | Fault | Restart | "Given" action | "Wait until" check)*
             "When" action
             ("Then" ["not" | "still"] check)*
comment   := "#" to the end of the line
```

- Tags before the first `Scenario:` apply to the file; tags right above a `Scenario:` apply to it only.
- Scenario names are unique within a file.
- A scenario has one `When` or more. After the `Then` lines another stage may start, and each `Then` only looks at what
  happened after the `When` above it. The scenario stops at the first stage that fails.

| Line | Meaning |
|---|---|
| `Given <action>` | Envyard does it, and goes on; a request that is answered 400 or more fails the scenario |
| `Wait until <check>` | goes on when the check is true, or fails after the `@timeout`. For what can be looked at now: a database, a Redis key, a metric or an HTTP GET |
| `Mock ...`, `Fault ...` | in place before the `When`, until the end of the scenario |
| `Restart [svc] [with env {...}]` | starts the service again, and waits until it is ready |

```
Scenario: an order is paid and then sent
  Given [HTTP] PUT /stock/SKU-1 inputs [inventory] with { "available": 10 }
  When [HTTP] POST /orders inputs [orders] with { "sku": "SKU-1" }
  Then [orders] [HTTP] responds 201 with { "id": "$id" }
  Wait until [orders] [SQL] query "SELECT 1 FROM orders WHERE id = '${id}' AND status = 'PAID'"
  When [HTTP] POST /orders/$id/send inputs [orders]
  Then [orders] [KAFKA_MESSAGE] outputs to (order-sent) exactly 1 times with { "orderId": "$id" }
```

| Tag of a scenario | Meaning |
|---|---|
| `@timeout('30s')` | how long each stage waits for its `Then` lines, and each `Wait until` (default 10s) |
| `@settle('2s')` | how long `Then not`, `exactly` and `at most` watch; see [Execution and timing](#execution-and-timing) |
| `@reset` | cleans the state before the scenario. `@reset('flow')`, only at the top of the file, does it once, before the first one |
| `@depends('name')` | does not run if that scenario, above in the same file, did not pass. Choosing one runs the other too |

### A scenario with a table

`Examples:`, at the end of a scenario, runs it once for each row, with `<name>` replaced by the value of that column
anywhere in its lines. `\|` is a `|` inside a value.

```
Scenario: an order of <quantity> is <status>
  When [HTTP] POST /orders inputs [orders] with { "sku": "SKU-1", "quantity": <quantity> }
  Then [orders] [HTTP] responds <code> with { "status": "<status>" }

  Examples:
    | quantity | code | status    |
    | 1        | 201  | CONFIRMED |
    | 999      | 409  | REJECTED  |
```

Each row is a scenario of its own in the reports. If the name has no column in it, the values are added to it.

### Instructions

**Actions**, performed by Envyard (in `When`, `Given` and in hooks):

| Instruction | Meaning |
|---|---|
| `[HTTP] <METHOD> <path> inputs [svc] with <json>` | Envyard sends this request to `svc` |
| `[HTTP] <METHOD> <path> inputs invalid [svc] with <json>` | the same, with a request that breaks the contract [on purpose](#what-is-wrong-on-purpose). Also `[KAFKA_MESSAGE] inputs invalid to (<topic>)` |
| `[KAFKA_MESSAGE] inputs to (<topic>) with <json>` | Envyard publishes this message to the topic |
| `[RABBITMQ] inputs to (<exchange>/<routing key>) with <json>` | the same, to an exchange; `(<queue>)` goes straight to a queue. It fails if no queue receives the message |
| `[SQS] inputs to (<queue>) with <json>` | Envyard sends this message to the queue |
| `[S3] inputs to (<bucket>/<key>) with <json or "text">` | Envyard writes this object |
| `[S3] inputs to (<bucket>/<key>) from "<file>"` | the same, with the content of a file of any type, up to 50 MB; the path is relative to the `.flowyard` file |
| `[SQL] executes "<sql>" on [svc]` | Envyard runs the statement on the database of `svc` |
| `[CRATE] executes "<sql>" on [svc]` | the same, on the CrateDB of `svc` |
| `[SQL] executes from "<file>.sql" on [svc]` | the statements of a file; also with `[CRATE]` |
| `[MONGO] executes <json> on [svc]` | Envyard runs the [command](https://www.mongodb.com/docs/manual/reference/command/) on the MongoDB database of `svc` |
| `[REDIS] executes "<command>" [with <json or "text">]` | Envyard runs the command, written as in `redis-cli`; what comes after `with` is its last argument |

**Stubs and faults** (before the `When`, or in hooks):

| Instruction | Meaning |
|---|---|
| `Mock [svc] [HTTP] <METHOD> <path> responds <status> [with <json>]` | during the scenario, `svc` answers this to that request |
| `Mock on (<topic>) [with <json>] outputs to (<topic>) with <json>` | during the scenario, Envyard answers each matching message of the first topic on the second |
| `Fault [svc] responds <status> [with <json>]` | every call to `svc` gets this answer |
| `Fault [svc] delays <duration>` | every call to `svc` is answered later (`3s`) |
| `Fault [svc] is unreachable` | the connections to `svc` are closed without an answer |
| `Fault [svc] ends` | in a later stage: `svc` works again |
| `Restart [svc] [with env {...}]` | only in scenarios: starts the pod of `svc` again, with these variables changed (`null` takes one away). The next scenario has the original ones |

**Checks** (in `Then`):

| Instruction | Meaning |
|---|---|
| `[from] [HTTP] <METHOD> <path> inputs [to] with <json>` | `to` received this request from `from` |
| `[svc] [KAFKA_MESSAGE] outputs to (<topic>) with <json>` | `svc` published this message to the topic |
| `[svc] [RABBITMQ] outputs to (<exchange>/<routing key>) with <json>` | `svc` published this message; `*` is any text, as in `(orders/*)` |
| `[svc] [SQS] outputs to (<queue>) with <json>` | `svc` sent this message to the queue |
| `[svc] [S3] outputs to (<bucket>/<key>) [with <json or "text">]` | this object was written after the trigger |
| `[svc] [HTTP] responds <status> [with <json>]` | the response to the trigger (`svc` is the target of the `When`) |
| `[svc] [SQL] query "<select>" [with <json>]` | the result of the query on the database of `svc` |
| `[svc] [CRATE] query "<select>" [with <json>]` | the same, on the CrateDB of `svc` |
| `[svc] [MONGO] query (<collection>) [<filter>] [with <json>]` | the documents of the collection that match the filter |
| `[svc] [HTTP] GET <path> responds <status> [matching "<regular expression>"] [with <json>]` | Envyard asks `svc` until it answers this |
| `[REDIS] key "<key>" [expires in <duration> [within <duration>]] [with <json or "text">]` | the key is there. `*`, `?` and `[` make it a pattern; `never expires` is for one without an end |
| `[REDIS] no key "<key>"` | the key is not there |
| `[svc] [METRICS] <name>{<label>="<value>"} increases by <n>` | the sum of the series with these labels, since the `When`. Also `does not change`, `is <n>`, `is at least <n>` and `is at most <n>` |
| `not [from] [HTTP] <METHOD> <path> inputs [to] [with <json>]` | `to` did **not** receive this from `from` |
| `not [svc] [KAFKA_MESSAGE] outputs to (<topic>) [with <json>]` | `svc` did **not** publish this |
| `not [svc] [S3] outputs to (<bucket>/<key>) [with <json or "text">]` | this object was **not** written after the trigger |
| `still <check>` | it is true now and [stays true](#then-still) until the services have nothing more to do. For a Redis key, `[SQL]`, `[CRATE]`, `[MONGO]` and an HTTP `GET` |

- Calls, messages and objects may say **how many times**, before `headers` and `with`: `exactly 2 times`, `at least 2 times`
  or `at most 1 time`. Without it, once is enough.
- `expires in 10m` accepts a tenth more or less; `within` says another margin. Durations go up to days: `30d`.
- `[METRICS]` reads the format of Prometheus, from `metrics` in the manifest. `[svc]` before `[REDIS]` is optional and only
  for who reads.
- `query` without `with` expects at least one row; `with [ {...}, ... ]` compares the rows in order
  (same count); `with { ... }` expects one of the rows to match. The same goes for documents.
- S3 objects: `*` in a checked key is any text (`exports/*.csv`). A string is compared with the content as text
  (`"a,b\n1,2\n"`; `"base64:..."` when it is binary), anything else as JSON. `headers` are `Content-Type` and
  `x-amz-meta-*`. S3 does not tell who wrote an object, only that it was not Envyard, and an object deleted right after
  it was written may not be seen. Only objects up to 1 MB can be compared.
- SQL goes between double quotes (single quotes inside are fine; `\"` escapes a double quote).
- MongoDB commands and filters are Extended JSON: `{ "$oid": "..." }`, `{ "$date": "2026-12-12T10:00:00Z" }`. The
  documents in the results are plain JSON: an ObjectId is its text, dates are RFC 3339, every number is a number.
  A filter may use a variable that a `Then` above captured: `{ "_id": { "$oid": "$id" } }`.
- `from "<file>"` in place of `with <json>` reads the JSON from a file, in requests, messages, mocks and checks. The path is
  relative to the `.flowyard` file.
- `with <json>` is optional for requests without a body (e.g. `GET`).
- JSON may span several lines: reading goes on until the brackets close. `headers {`, `with {` and
  `outputs to (` may also start a new line.
- Method and path are always written in the line. The contract is used to validate them, not to
  infer them.

### What is wrong on purpose

`check` takes what breaks a contract for a mistake. To see what a service does with it, say that it is meant:

```
Scenario: a quote without the product is refused
  When [HTTP] POST /quotes inputs invalid [pricing] with { "quantity": 2 }
  Then [pricing] [HTTP] responds 400

Scenario: a corrupt message does not stop the next one
  Given [KAFKA_MESSAGE] inputs to (product-changed) with raw "base64:AP/+gA=="
  When [KAFKA_MESSAGE] inputs to (product-changed) with { "type": "PRICE", "sku": "SOFA", "price": 2 }
  Then [REDIS] key "price:SOFA" with 2
```

- `invalid` only takes away the validation of that line, and `check` warns when the line breaks nothing.
- `with raw "<text>"` or `with raw "base64:..."` is the content as it is, without JSON or a schema: in requests, in messages
  and in what `Mock` and `Fault` answer.

### Then still

A `Then` passes the first time that it is true, so it cannot tell that something was **not** taken away: it passes before
the service did anything. `Then still` looks until the services have nothing more to do, like `Then not`, and fails the first
time that it is not true:

```
Scenario: a change of photo leaves the price as it is
  Given [REDIS] executes "SET price:RUG 80"
  When [KAFKA_MESSAGE] inputs to (product-changed) with { "type": "PHOTO", "sku": "RUG" }
  Then still [REDIS] key "price:RUG" with 80
```

### Headers

Every HTTP and message instruction takes `headers {...}` before `with`. Actions and mocks send them, checks
compare them (only those written; HTTP ignores the case of the names, messages do not):

```
When [HTTP] POST /orders inputs [orders] headers { "Authorization": "Bearer test" } with { "sku": "SKU-1" }
Then [orders] [KAFKA_MESSAGE] outputs to (order-created) headers { "tenant": "acme" } with { "sku": "SKU-1" }
```

Values are strings. A message header that is not text is written `base64:<data>`. In RabbitMQ, properties are headers too
(`correlation-id`, `reply-to`, `content-type`, `message-id`, `type`...); in SQS, headers are the message attributes, plus
`MessageGroupId` and `MessageDeduplicationId` for FIFO queues. Contracts do not validate
headers.

### Variables

A string that is just `$name`, in the JSON or the headers of a `Then` or `Wait until`, **captures** a value in the first
line that uses it; the next lines must have the same value. This follows an id along a flow:

```
Then [orders] [KAFKA_MESSAGE] outputs to (order-requested) with { "correlationId": "$id" }
Then [billing] [KAFKA_MESSAGE] outputs to (order-result) with { "correlationId": "$id" }
```

- The first message (or request) that matches the rest of the line is the one captured; lines that use the
  variable wait for it. Variables last for one scenario; those of `Before Flow:`, for all of the file.
- Once captured, it can be used in the next actions, mocks and checks. Inside another text it is `${id}`; in paths and Redis
  keys, `$id` is enough: `GET /orders/$id`, `"SELECT 1 FROM orders WHERE id = '${id}'"`. In a path and in SQL it is escaped.
- `as $name`, at the end of a check, keeps all of what it found: the message, the body or the rows.
- An action can send a variable again, with changes: `with $order and { "quantity": 3 } without ("debug", "customer.email")`.
  `and` changes fields, also inside other objects, and `without` takes them away.
- `Then not` only compares: a `Then` above it must capture the variable.
- The value is compared as text, so a number in a body equals the same number in a header.

```
Then [orders] [KAFKA_MESSAGE] outputs to (order-created) with { "sku": "SKU-1" } as $event
When [KAFKA_MESSAGE] inputs to (order-created) with $event        # the same event again
Then not [billing] [HTTP] POST /invoices inputs [invoices]
```

### Kafka mocks

`Mock on` replaces the services that would answer a message, so that the service that waits for the answer can
be tested alone:

```
Mock on (order-requested) with { "correlationId": "$id" } outputs to (order-result) with { "correlationId": "$id", "status": "CONFIRMED" }
```

- The `on` part is compared like a check, and what it captures can be used in the reply. Without `with`, it
  matches any message. The reply keeps the key of the message.
- When several lines match a message, the last one for each output topic answers.
- The messages of a mock are marked in the report and do not satisfy `Then [svc] ... outputs to`.
- Do not mock a topic in a flow where its real publisher runs: both would answer (`plan` warns). Scenarios of a
  `@flow` share the environment, so put them in another `@flow`.

### JSON matching

- Only the fields written in the scenario are compared; extra fields in the real message are ignored.
- `"*"` accepts any value (the field must exist).
- Numbers compare by value (`39.80` equals `39.8`).
- Arrays must have the same length; elements are compared one by one, each one partially.
- `with exactly {...}` accepts no other field, at any depth. For one object inside, `{ "$exactly": {...} }`; `{}` accepts any
  object, and `{ "$exactly": {} }` only an empty one:

```
Then [pricing] [KAFKA_MESSAGE] outputs to (order-priced) with {
  "orderId": "1",
  "prices": { "$exactly": { "TABLE": 120 } }
}
```

### Execution and timing

- The `When` is the **trigger** of its stage: it runs once. An HTTP trigger waits 30s for the response, or `@timeout` when
  that is longer.
- If the trigger fails (e.g. no response in time), every `Then` is checked once and the report still shows
  what happened, so you can see where the flow stopped.
- Every `Then` is a **check with a timeout** (default 10s; `@timeout('30s')` on the file or the
  scenario). The order of `Then` lines is only for reading: parallel calls pass.
- At the trigger, Envyard notes the position of every Kafka topic and clears the proxies'
  recordings, so checks only see what happened after it.
- Checks with a **limit** (`Then not`, `exactly`, `at most`, `does not change`, `increases by`) fail as soon as there is too
  much. They watch until the others are done and the services have nothing more to do: no request going on, no message
  to read, for 0.6s; or until 2s after the trigger. With RabbitMQ or SQS in the flow they always watch for the 2s.
- **Use `@settle('5s')` when something happens later by itself**: an outbox that is read every few seconds, a timer, a retry.
  From outside the service looks idle until then. With `@settle`, the checks watch for all of that time.
- `Mock` lines (of the scenario and of its hooks) are installed before the hooks run and removed
  afterwards: each scenario starts without the previous one's stubs.

### Hooks

- `Before Flow:` runs once, before the first scenario of the file.
- `Before Scenario:` runs before each scenario.
- Both accept the same actions as `When`, without the keyword, and `Wait until`, `Mock` and `Fault` lines.

### Choosing what to run

| Option of `envyard test` | Runs |
|---|---|
| `--flow orders` | the scenarios of one flow |
| `--scenario "payment is refused"` | one scenario: its name, a part of it, a pattern with `*`, or `file.flowyard:42`. Repeatable |
| `--failed` | the scenarios that failed the last time that each one ran |
| `--uses payments` | the flows in which `payments` runs for real, e.g. to test a new version of it |
| `--together` | every flow in one environment, with all that they need: one deploy instead of one per flow |

With `--together`, a service that one flow mocks and another runs for real is real for both: `plan --together` warns about
it, and a scenario that counts on the mock may fail. It also needs the memory for all the services at once.

Every `up` and `test` ends with where its time went: `time: 35.8s (cluster 0.2s, images 21.5s, ... scenarios 7.2s)`.

### When something does not start

- A service that does not become ready fails the flow with the reason and the end of its log, without the lines of the
  stack traces. Envyard does not wait for the whole `--timeout` when waiting is useless: the service ended 3 times, its
  image cannot be pulled, or there is no room for it.
- When a flow fails, the whole logs of its services are kept in `.envyard/<flow>/logs`.

### One run at a time

A cluster runs one flow at a time. A second `test`, `up`, `down` or run of the UI on the same cluster says what is using it
and waits for it to finish; `test` and `up` fail instead with `--no-wait`. Workspaces with another `cluster.name` do not get
in each other's way. Several teams can share a cluster with [a server](#a-server-for-several-teams).

### Cancelling

Ctrl+C, or Cancel in the UI, stops what is running: builds, `kubectl`, the scenario. A cluster that was being created is
deleted. One that was there stays, and the next run goes on from it. A second Ctrl+C ends Envyard without waiting.

### Local builds

- Up to 4 services of `--local` are built at the same time; each line of their output says whose it is. With
  `build.type: command`, the commands of different services must not write to the same files.
- A `jib` service is not built again while its folder, the `pom.xml` of its parents, `JAVA_HOME` and Maven's options are
  the same, and Docker still has its image. `target` is not looked at. When Envyard cannot tell, it builds: dependencies
  that are a `SNAPSHOT`, a range or `LATEST`, or other modules of the same project.
- `dockerfile` and `command` always run: Docker has its own cache.
- `--rebuild` builds everything, e.g. after changing Maven's `settings.xml`.

### Reuse and reset

- Every scenario of a `@flow` shares the same environment.
- The environment stays up after a run. Running the same flow again keeps it, with its data, and replaces only what
  changed in the services. If the flow now has other services, mocks or infrastructure, it starts from scratch.
- Flows and scenarios run one at a time. A failed scenario does not stop the next one, and a flow that cannot be
  deployed (e.g. a service that does not build) counts as failed and the next flow runs.
- `@reset` (on the file or a scenario) or `--reset` cleans state before the scenario, without
  recreating anything. The messages go first, so that no service writes to a database that was just emptied:
  - Postgres and MySQL: `TRUNCATE` (`RESTART IDENTITY CASCADE` on Postgres) on every table of every database of the flow,
    except migration history (Flyway, Liquibase, `schema_migrations`);
  - MongoDB: deletes every document of every collection, except those of Mongock. Indexes stay;
  - CrateDB: deletes every row of every table, with the same exceptions;
  - Consul: puts the keys back as they were when the flow started. Keys held by a session (locks) and the registered
    services stay;
  - S3: deletes every object. Buckets stay;
  - Redis: `FLUSHALL`;
  - RabbitMQ and SQS: empties the queues (in RabbitMQ, those in `consumes`);
  - Kafka: waits, up to 45s, until **every consumer group has no lag**, so messages of the previous scenario do
    not leak into the next one. When it takes long, the scenario says which group it waited for. Topics and groups are kept. Lag that nobody is consuming does not block the
    reset: groups without members, and partitions where a group never committed (a consumer that starts at
    the latest offset), are given up after 6s without progress.

## How a flow is planned

A flow is every `.flowyard` file with the same `@flow` (by default, found under the workspace
folder). A scenario with a `check` error does not run and counts as failed; the others of its flow run. An error outside the
scenarios (tags, hooks) leaves out the whole file.

```
participants = targets and callers of HTTP instructions (hooks included)
               + publishers checked on Kafka, and services with a database, a metric or an endpoint to
                 look at, across every scenario of the flow
real         = participants ∪ --with − --mock
mocked       = dependencies of real services that are not real
skipped      = catalog − real − mocked
infra        = requires.infra of real services (+ kafka, rabbitmq, sqs, s3 and redis when a scenario uses them)
local        = --local (real services only; "all" means every real one)
entrypoint   = target of the first HTTP When; exposed on the host (hostPort) for manual use
```

- A service that only **consumes** a checked message does not run: Envyard reads the topic itself.
- The target of a `Then not ... inputs [to]` does not become a participant: the forbidden call is
  seen by the proxy, even in front of a mock. `[SQL]` and `[MONGO]` do make a service a participant: databases
  only exist for real services.
- What the scenarios do not observe is mocked even if it is called (in the example `orders` flow,
  `payments` and `inventory` are mocks).
- A service prepared by a hook (e.g. `PUT /inventory/...` in `Before Flow`) is a participant: it has
  to be real to keep the data.
- `--mock` on an **observed** service (the caller of an HTTP `Then` or the publisher of a Kafka
  `Then`) prints a warning: those checks will fail against a mock.
- Every mocked service needs `mock.wiremock` or `provides.http.openapi`.
- Postgres, MySQL and MongoDB run **one instance** each, with **one database per service**.

## What `check` verifies

`envyard check` needs no cluster. For every `.flowyard`:

| Rule | Level |
|---|---|
| syntax, one `@flow`, a `When` in each scenario, unique names, `@depends` on a scenario above | error |
| every `[svc]` exists in the catalog | error |
| HTTP: the target has `provides.http.openapi` | warning (cannot validate) |
| HTTP: `METHOD path` exists in the target's OpenAPI (`/inventory/{sku}` accepts `/inventory/SKU-1`) | error |
| HTTP: the JSON matches the request schema; **actions** must have the `required` fields, **checks** (partial) need not | error |
| HTTP: a field the schema does not have (likely a typo) | error |
| `responds`: the status is declared for the trigger's operation and the JSON matches it | error |
| `responds`: `[svc]` is the target of the `When` | error |
| Message `outputs`: the topic, queue or exchange is in the `provides.events` of `svc` | error |
| Messages: the JSON matches the channel payload in the AsyncAPI (2.x or 3.x), or the Avro or Protobuf schema | error |
| Message `inputs`: a topic, queue or exchange unknown to the catalog | warning |
| `[from] ... inputs [to]`: `from` declares `to` in `requires.services` | error |
| `Mock`: the operation exists, the status is declared and the JSON is a **complete**, valid response | error |
| `Mock on`: both messages match the AsyncAPI; the one sent has the `required` fields | error |
| a variable is captured before it is used | error |
| `[SQL]`: the service declares `postgres` or `mysql` in `requires.infra` | error |
| `[MONGO]`: the service declares `mongodb`, and the command or filter is valid | error |
| `[REDIS]`: some service declares `redis` in `requires.infra` | error |
| an `External` service is only mocked, made to fail or checked for the calls that it gets | error |
| `[S3]`: the service (any service, for `inputs`) declares the bucket in `requires.infra.s3.buckets` | error |
| `Then not` only with HTTP calls, messages, S3 objects and Redis keys; `Mock`, `Fault` and `Restart` only before a `When` | error |

The contract is the source of truth: when the `payments` OpenAPI changes, scenarios that fell out of
date fail before anything runs.

## Mocks

| Priority | Source | Engine |
|---|---|---|
| 1 | `mock.wiremock` (the standard folder, with `bodyFileName` from `__files/`) | WireMock |
| 2 | `provides.http.openapi` | Prism (answers with the `examples`) |
| — | `Mock [...]` in a scenario | the recording proxy answers before forwarding (works for mocks **and** real services) |

## Infrastructure

| Capability | Image | Notes |
|---|---|---|
| `postgres` | `postgres:16-alpine` | user and password `envyard`; one database per service |
| `mysql` | `mysql:8.4` | user and password `envyard`; one database per service. `BOOLEAN` columns are `0`/`1`. [Or MariaDB](#another-version-of-the-infrastructure) |
| `mongodb` | `mongo:8.0` | a replica set of one member, so transactions and change streams work; no authentication |
| `cratedb` | `crate:6.5.2` | one node with a 384 MB heap (about 600 MB of memory); user `crate`, no password |
| `consul` | `hashicorp/consul:2.1.1` | behind the agent, which registers the services at their proxies |
| `s3` | [RustFS](https://github.com/rustfs/rustfs) | S3 API; MinIO no longer publishes images |
| `rabbitmq` | RabbitMQ 4 | its tracer copies every published message to the agent |
| `sqs` | ElasticMQ | behind a recording proxy that tells which messages were sent |
| `kafka` | Redpanda (dev-container mode) | Kafka API and Schema Registry, light; topics are created on first use. [Or Apache Kafka](#another-version-of-the-infrastructure) |
| `redis` | `redis:7-alpine` | |

## How scenarios are observed

- Every service of the flow, real or mock, has two Kubernetes Services: `<svc>` points to a
  **recording proxy**, and `<svc>-real` points to the pod. The proxy forwards everything and records
  method, path, body, status and **caller** (identified by the calling pod's IP).
- The proxy also holds the scenario's `Mock` stubs: a request that matches one is answered directly
  (the last matching `Mock` line wins).
- An **agent** inside the cluster performs the actions, reads Kafka, runs SQL, resets state and
  gathers the proxies' recordings. The CLI talks only to it, through `kubectl port-forward`.
- The proxy keeps each request and response in memory: requests over 16 MB get a `413`, and a response reaches the caller
  only when it is complete. WebSockets and server-sent events go through as they come, without their content in the
  recording. Of each body, the recording has up to 1 MB. gRPC does not go through it on the main port: see [Other ports](#other-ports).
- The response of a `When` is checked as the service sent it: a redirect is not followed. It may have up to 16 MB.
- Kafka is read like a consumer with `read_committed`: a message counts when its transaction is committed.
- Proxy and agent are the same small Go binary, `envyard-runtime`.

## History, bug reports and coverage

Every run of `envyard test` and of the UI stays in `.envyard/runs`, up to the last 300: the result of each line with what
it got, the requests and messages, the versions of the images (with their digests) and, for the scenarios that failed, the
logs of the services while they ran.

| Command | Shows |
|---|---|
| `envyard history` | the last runs; scenarios that are flaky (they changed between passing and failing more than once) or slower (over 1.5 times their usual time); failures by cause |
| `envyard bug ["scenario"]` | a failed scenario as a bug report in Markdown: how to repeat it, the lines, the error, the last exchanges, the versions |
| `envyard coverage [--service orders]` | for each answer in the OpenAPI and each message of a service, whether a scenario has a line for it (declared) and whether it happened in the last runs (observed) |

The UI has the same in *Insights* and in each run; a failed scenario also shows the last messages that were seen, and its logs
by `When`. The pages *Scenarios* and *Cluster* have every scenario with its last results, to run any of them, and the pods with
why they do not start. Ctrl+K searches. A run in which the environment itself failed does not count as a failure
of its scenarios.

Failures have one of these causes: `infra`, `test`, `assertion` or `unknown`. The workspace can name its own, with regular
expressions; the first one that matches counts:

```yaml
# envyard-workspace.yaml
failures:
  - { match: "HikariPool.*timed out", cause: database pool }
```

## A server for several teams

`envyard server` runs on a shared machine with Docker, kind, kubectl and git. The teams use its UI from their browsers, and
the CI sends runs to it. There is **one cluster**; each team has a workspace, a queue, a history and a namespace.

```yaml
# envyard-server.yaml; the paths are relative to this file
cluster: envyard-server          # only the server uses it (this is the default)
listen: 0.0.0.0:7070             # default 127.0.0.1:7070
url: https://envyard.acme.com    # how people reach it, if something in front of it has another address
tls: { cert: cert.pem, key: key.pem }
# plaintext: true                # instead of tls, when something in front of the server has it
memory: 24Gi                     # for all the teams; default: what the cluster has, less 1 GiB
timeout: 1h                      # of a run (this is the default)
keep: 2h                         # how long an environment from "up" stays when others need its room (this is the default)

teams:
  checkout:
    workspace: checkout/envyard-workspace.yaml   # a folder for each team
    pull: true                   # "git pull --ff-only" in that folder before each run
    memory: 8Gi                  # the most that its environment can have; default: no limit
    secrets: checkout.env        # its {{secret.NAME}}, as NAME=value lines
    entryPort: 7101              # where the entrypoint of its flow answers
    builds: false                # true: it may build services here, from their git refs

users:
  ana: { token: "sha256:...", teams: [checkout] }
  ci:  { token: "sha256:...", teams: ["*"] }
```

```bash
envyard server token ana                  # prints the token, only once, and the line for the configuration
envyard server -c envyard-server.yaml
```

### How the teams share it

- The runs of a team go one after the other, in order. Those of different teams go at the same time.
- Before a deploy, the server adds up the memory limits of its pods. Without room for it, the environment that has been idle
  for longer is deleted, whatever its team; if all of them are in use, the run waits and its log says for whom.
- `down` deletes only the namespace of the team. The `cluster` of the workspace is ignored: the server chooses it.
- The server runs published images (`--tag`) and, with `builds: true`, git refs. It cannot see the code in your machine.

### From the CI

```bash
export ENVYARD_TOKEN=...                  # from the secrets of the CI
envyard submit --server https://envyard.acme.com --team checkout --tag orders=pr-42 --junit out/junit.xml
```

It shows the log of the run, waits for it and fails if a scenario does. If it is interrupted, the run is cancelled. The same
over HTTP, with the header `Authorization: Bearer <token>`:

| Request | Does |
|---|---|
| `POST /t/<team>/api/runs` with `{"kind": "test", "flow": "orders", "tags": {"orders": "pr-42"}}` | starts a run (`test`, `up` or `down`) and answers with its `id` |
| `GET /t/<team>/api/runs/<id>` | the run, with its `status` |
| `GET /t/<team>/api/runs/<id>/stream` | its log and progress, as server-sent events |
| `GET /t/<team>/api/runs/<id>/junit.xml` | its JUnit report |
| `POST /t/<team>/api/runs/<id>/cancel` | cancels it |

### What to know before installing it

- **The teams do not get in each other's way, but they are not protected from each other.** Their pods are in one cluster,
  without network policies. Do not use it for teams that must not trust each other.
- Whoever can change the workspace of a team runs commands on the server (`contracts.fetch`); with `builds: true`, so does
  whoever can push to the repositories of its services. Run it with a user that has nothing else on that machine.
- A service of a git repository reads only files of that repository, and the secrets of a team come only from its `secrets`
  file, never from the environment of the server. Any branch of its services can use them.
- The server pulls images with the `docker login` of its user: give that user access only to what the teams may run.
- `entryPort` has no login. Leave it out if the port can be reached by people who should not call it.
- The tokens do not expire: to take one away, delete its line and start the server again. Browsers stay logged in for 12 hours.
- The history and the reports have the requests, messages and logs as they were. Use test data.
