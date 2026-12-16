<p align="center">
  <img src="docs/assets/banner.png" alt="Envyard — your local environment yard" width="100%">
</p>

# Envyard

Ephemeral environments on **kind** (local Kubernetes), derived from your **test scenarios**.

You describe how services talk to each other in **`.flowyard`** files. Envyard works out who takes
part, runs those services **for real**, adds the **infra** they ask for (Postgres, MySQL, CrateDB, MongoDB, Kafka, RabbitMQ, SQS, Redis, S3, Consul) and
**mocks generated from the contracts** for everything else. Then it triggers each scenario and
verifies every interaction. It works with any language: it only sees containers, environment
variables, HTTP, messages (Kafka, RabbitMQ, SQS) and contracts (OpenAPI, AsyncAPI, Avro, Protobuf).

```
@flow('checkout')

Scenario: approved order
  When [HTTP] POST /checkout inputs [gateway] with { "sku": "SKU-1", "quantity": 2 }
  Then [gateway] [HTTP] POST /orders inputs [orders] with { "sku": "SKU-1", "quantity": 2 }
  Then [orders] [HTTP] POST /payments inputs [payments] with { "amount": 39.80 }
  Then [payments] [KAFKA_MESSAGE] outputs to (payment-processed) with { "status": "APPROVED" }
  Then [gateway] [HTTP] responds 200 with { "order": { "status": "CONFIRMED" } }
```

**Why:** testing a change that crosses several services usually means a shared staging
environment that is always broken, has a queue, and where one test disturbs another. Envyard gives
each person, in minutes, an environment of their own with only what their scenarios need.

- Reference (manifests, `.flowyard` syntax, what `check` verifies): [`docs/reference.md`](docs/reference.md)

---

## Quick start

Requires **Docker**, **kind** and **kubectl** to run environments.
Java services with `build.type: jib` also need Maven, unless they have its wrapper (`mvnw`).

**1. Install.** Download the archive for your system (`darwin-arm64` is a Mac with Apple silicon, `darwin-amd64` one with
Intel), take `envyard` out of it and put it in a folder of your PATH. There is nothing else to install: the program that
Envyard runs in the cluster is inside. The binaries are not signed, so the system may block them the first time:

- macOS: `xattr -d com.apple.quarantine envyard`
- Windows: in the warning, *More info* and then *Run anyway*

Or build it, with **Go 1.26+**. Then keep the clone, and the binary inside it: Envyard compiles from there what it runs in
the cluster.

```bash
git clone git@github.com:sapphire-labs-dev/envyard.git && cd envyard
go build -o bin/ ./cmd/envyard      # bin/envyard (or bin/envyard.exe); put bin/ on your PATH
```

**2. Try it** with an example of this repository:

```bash
cd examples/acme
envyard doctor                      # checks tools, Docker, the workspace and the cluster
envyard check                       # validates the scenarios against the contracts (no cluster)
envyard test --local all            # builds the services, deploys each flow and runs its scenarios
envyard ui                          # the same from the browser
```

**3. Use it with your services:**

```bash
envyard init                        # creates envyard-workspace.yaml; --from docker-compose.yml converts one
envyard add service ../orders       # writes its envyard.yaml from its files (Spring Boot: port, databases, topics, calls...)
```

What it could not find is a `TODO` in the file. See [Starting a workspace](docs/reference.md#starting-a-workspace).

`envyard --help` lists every command; `envyard <command> --help` shows its options and examples.

## 1. Validate scenarios (`check`)

```bash
envyard check                         # every *.flowyard under the workspace folder
envyard check flows/checkout.flowyard # one file
```

`check` needs no cluster. Among other things it verifies that:

- the services exist in the catalog and callers declare their dependencies;
- `METHOD /path` exists in the target's OpenAPI;
- JSON bodies match the schemas (typos in field names, types, enums, required fields);
- the Kafka topic is published by that service and the message matches its AsyncAPI;
- the status of `responds` is declared in the contract.

```
typo.flowyard:4: error: request body does not match the contract of [gateway] POST /checkout: $: unknown field 'qty' (contract has: quantity, sku)
typo.flowyard:4: error: request body does not match the contract of [gateway] POST /checkout: $: missing required field 'quantity'
typo.flowyard:5: error: [orders] does not declare topic (payment-processed) in provides.events (declared: order-created)
```

The full `.flowyard` syntax is in the [reference](docs/reference.md#the-flowyard-format).

## 2. Bring up a flow's environment

A flow is the `@flow('name')` of the `.flowyard` files. The services the scenarios use run for
real; what they call but the scenarios do not observe becomes a mock.

```bash
envyard flows                                     # flows found and what each one needs
envyard plan --flow checkout                      # real / mock / infra
envyard plan --flow orders --local orders         # only orders is real; payments and inventory are mocked
envyard render --flow checkout -o out/            # only writes the Kubernetes YAML
envyard up --flow checkout --local all            # creates the cluster, builds, applies, waits
curl -X POST localhost:30080/checkout -H 'Content-Type: application/json' -d '{"sku":"SKU-1","quantity":2}'
envyard status
envyard down
```

The entrypoint (the target of the first `When`) is exposed on `localhost:30080`, only to your machine.

| Option | Effect |
|---|---|
| `--local a,b` / `--local all` | build from the local folder (the service must be real in the plan) |
| `--local orders=../orders` | build from a working copy |
| `--with x` | run `x` for real even if no scenario uses it |
| `--mock x` | force `x` to be mocked (warns if the scenarios verify what `x` does) |
| `--tag pr-42` / `--tag payments=pr-42` | tag of published images, for all services or one |
| `--skip-build` | reuse the local image already built |
| `--rebuild` | build the local images even if their code did not change |

## 3. Run the scenarios (`test`)

```bash
envyard test --flow checkout --local all          # deploys and runs the scenarios
envyard test --flow checkout --skip-deploy        # runs again against what is already up
envyard test --local all --junit out/junit.xml    # every flow, with a report for CI
envyard test --local all --report out/report.html # HTML report with each scenario's diagram
envyard test --scenario "approved order"          # only this one; also file.flowyard:42
envyard test --failed                             # only what failed the last time
envyard test --uses payments --tag payments=1.4   # a version, in every flow that runs it
envyard test --together                           # every flow in one environment: one deploy
```

The HTML report is a single file (open it in a browser or keep it as a CI artifact). For each
scenario it shows the `.flowyard` lines with ✓/✗ and a **sequence diagram of what really happened**
after the trigger: blue is the `When`, green what a `Then` verified, red what a `Then not`
forbade, grey what happened without anyone checking it. Each arrow opens the request, the response
or the message.

Besides HTTP and Kafka, a scenario can:

```
@reset                                    # cleans databases, Redis and Kafka lag before the scenario
Scenario: a declined payment rejects the order
  Mock [payments] [HTTP] POST /payments responds 201 with { "id": "pay-999", "status": "DECLINED" }
  When [HTTP] POST /orders inputs [orders] with { "sku": "SKU-1", "quantity": 2 }
  Then [orders] [SQL] query "SELECT status FROM orders" with [ { "status": "REJECTED" } ]
  Then not [orders] [KAFKA_MESSAGE] outputs to (order-created) with { "status": "CONFIRMED" }
```

A scenario may have several steps, make a service fail or restart it, and look at Redis, metrics and how many times
something happened:

```
Scenario: the supplier fails, and comes back
  Fault [supplier] responds 503
  When [HTTP] GET /products/LAMP-1 inputs [catalog]
  Then [catalog] [HTTP] responds 200 with { "stock": null }
  Fault [supplier] ends
  When [HTTP] GET /products/LAMP-1 inputs [catalog]
  Then [catalog] [HTTP] GET /stock/LAMP-1 inputs [supplier] exactly 1 times
  Then [REDIS] key "product:LAMP-1" expires in 10m
  Then [catalog] [METRICS] catalog_cache_total{result="miss"} increases by 1
```

It can say that nothing else may be there, that something has to stay, or break a contract on purpose:

```
Scenario: an order has the prices of its products, and no others
  When [KAFKA_MESSAGE] inputs to (order-placed) with { "orderId": "1", "skus": ["TABLE"] }
  Then [pricing] [KAFKA_MESSAGE] outputs to (order-priced) with { "prices": { "$exactly": { "TABLE": 120 } } }
  Then still [REDIS] key "price:LAMP"

Scenario: a corrupt message changes nothing
  When [KAFKA_MESSAGE] inputs to (product-changed) with raw "not even JSON"
  Then not [pricing] [KAFKA_MESSAGE] outputs to (order-priced)
```

It can also send and check `headers {...}`, follow an id along the flow with a variable, and stand in for the
services that would answer a message:

```
Scenario: the reply confirms the order
  Mock on (order-requested) with { "correlationId": "$id" }
    outputs to (order-result) with { "correlationId": "$id", "status": "CONFIRMED" }
  When [HTTP] POST /orders inputs [orders-api] headers { "X-Tenant": "acme" } with { "sku": "SKU-1", "quantity": 2 }
  Then [orders-api] [KAFKA_MESSAGE] outputs to (order-requested) with { "correlationId": "$id" }
  Then [orders-api] [HTTP] responds 200 with { "status": "CONFIRMED", "correlationId": "$id" }
```

Every service runs behind a proxy that records what it receives; an agent inside the cluster
triggers the `When`, reads Kafka from the moment of the trigger and checks each `Then` until the
`@timeout`. A failure looks like this:

```
  FAIL  approved order
        - line 20: no matching message on (payment-processed); 1 message(s) seen, closest:
          message differs: $.status: expected "DECLINED", got "APPROVED" (got {...})
        - (waited 3s; set @timeout('...') to wait longer)
```

Every run stays in the history of the workspace:

```bash
envyard history                                   # last runs, flaky and slower scenarios, failures by cause
envyard bug                                       # the last failure as a bug report, ready to paste
envyard coverage                                  # what the contracts have and no scenario touches
```

## 4. Published images: build only what you are changing

A service that you do not build runs its published image. Envyard only pulls images: publishing is up to each team's CI.

```bash
envyard test --local all                          # nothing is published yet: build everything here
envyard test --local orders                       # orders from your folder; the rest from the registry
envyard test --tag payments=pr-42 --local orders  # your orders against another version of payments
```

If an image is not published, Envyard says so before deploying.

The example uses `registry.local: true`: Envyard runs a registry on `localhost:5001` that kind uses as a mirror of
`ghcr.io`. To play the role of the CI, push an image there: `docker push localhost:5001/acme/payments:pr-42`.

With a private registry, remove `registry.local` and run `docker login` once: Envyard gives that login to the kind
cluster, so it can pull the images your CI published.

## 5. Catalog in git repositories (one per team)

At a company each service lives in its team's repository. The workspace only points at them:

```yaml
services:
  orders:   { repo: git@github.com:acme/orders.git }
  payments: { repo: git@github.com:acme/payments.git, ref: main }
```

Envyard clones them into `.envyard/repos/` and reads `envyard.yaml` and the contracts from there:

```bash
envyard check                                     # shows where each service came from (repo, ref, commit)
envyard check --ref payments=feature-x            # does the payments team's branch break my scenarios?
envyard test --local orders=../orders             # my orders from my working copy; the rest from git/registry
```

## 6. Envyard UI

```bash
envyard ui          # opens http://localhost:7070
```

- **Map** of the workspace architecture; pick a flow to see what runs for real, what is mocked and what is left out.
- **Run** test/up/down with the same options as the CLI, following a **live pipeline**. A run can be
  cancelled, as with Ctrl+C in the terminal.
- **Scenarios**: every one as it is written, with its last results and a button to run only it.
- **History** of runs with the report (sequence diagrams), the last messages of what failed and the logs, by step.
- **Insights**: flaky and slower scenarios, failures by cause and contract coverage.
- **Cluster**: the pods, how many times they restarted and why. Ctrl+K searches scenarios, flows and services.

To share one machine among several teams, and to run from the CI, there is `envyard server`: one cluster, with a login, a
queue and a namespace for each team. See the [reference](docs/reference.md#a-server-for-several-teams).

The app is embedded in the binary. To work on it: `cd ui && npm install && npm run dev` (serves on
:5173 and uses the API of an `envyard ui --no-open` running on :7070); `npm run build` updates
`internal/ui/dist`.

## 7. Adopting it in your project

1. **In each service repository**, there is an `envyard.yaml`. `envyard add service <folder>` writes the first version; this is
   what is in it:

   ```yaml
   apiVersion: envyard.io/v1alpha1
   kind: Service
   name: payments
   image:
     repository: ghcr.io/yourcompany/payments
     build: { type: jib }               # or dockerfile / command
   port: 8080
   health: /actuator/health
   provides:
     http: { openapi: api/openapi.yaml }
     events:
       - { topic: payment-processed, asyncapi: api/asyncapi.yaml }
   requires:
     infra:
       kafka:
         env: { SPRING_KAFKA_BOOTSTRAP_SERVERS: "{{bootstrapServers}}" }
     services:
       ledger:
         env: { LEDGER_BASE_URL: "{{url}}" }
   ```

   Any language works: you say **which env var** gets **which value**
   (e.g. Node with `DATABASE_URL: "{{url}}"`, Go with `REDIS_ADDR: "{{host}}:{{port}}"`).

2. **In a platform repository**, create `envyard-workspace.yaml` with the catalog of services.
3. **Write the scenarios** in `.flowyard` files and run `envyard check`.

Field and output reference (`{{jdbcUrl}}`, `{{bootstrapServers}}`...):
[`docs/reference.md`](docs/reference.md#service-manifest).

## 8. Before using it at work

- **A workspace is code.** `contracts.fetch` of the workspace and, when you build a service, its `image.build` run on your
  machine with your permissions: use only workspaces and repositories that you trust. Even `envyard check` runs
  `contracts.fetch`.
- **Use test data.** Reports, the history of the UI and `.envyard/` have the requests, messages and logs of the services
  as they were. Envyard keeps `.envyard/` out of git; take care of the reports that you share.
- **Secrets**: write `{{secret.NAME}}` in manifests and scenarios, and Envyard reads the value from your machine and hides
  it from what it writes ([how](docs/reference.md#secrets)). Anything else in `env` is written as it is.
- **Logins**: for private registries, the `docker login` of the registries in use is copied to the local kind cluster, and
  stays there until `envyard down`.
- Envyard only talks to the kind cluster of the workspace, with a kubeconfig of its own: it neither reads nor changes yours.
  `envyard kubectl` is for looking inside. `envyard down` deletes that cluster with all it has: do not give it the name of one you use for something else.
- The entrypoint, the UI and the local registry listen on `127.0.0.1`. The infrastructure has fixed passwords, and is
  reachable only inside the cluster.

## 9. Layout

```
cmd/envyard          CLI
cmd/envyard-runtime  in-cluster binary: recording proxy and agent
internal/agentapi    what the CLI and the agent say to each other
internal/engine      orchestration (deploy, test) shared by the CLI and the UI
internal/ui          server of `envyard ui` (embedded app)
internal/scaffold    `envyard init` and `envyard add service`: what the files of a service say of it
internal/server      `envyard server`: teams, login, memory, and the client of `envyard submit`
internal/history     the runs, and what they say: flaky scenarios, causes, bug reports
internal/coverage    contracts against scenarios and runs
ui/                  the app's source (Svelte)
tools/release        builds the binaries to download: go run ./tools/release -version 0.2.0
internal/flowyard    .flowyard parsing and check
internal/contract    OpenAPI/AsyncAPI and JSON validation
internal/plan        slicing (real / mock / infra)
internal/infra       one file per technology: its image, what it gives to services, how it is prepared and reset
internal/render      Kubernetes YAML
internal/runner      runs the scenarios against a deployed flow
internal/report      HTML and JUnit reports
internal/execx       kind, kubectl, docker, image builds
internal/buildcache  tells which services do not need a new build
internal/runtime     the proxy and the agent of envyard-runtime
examples/acme        5 Spring Boot services + flows/checkout.flowyard and flows/orders.flowyard
examples/request-reply  HTTP request that waits for a reply over Kafka, with port-less workers (Go)
examples/ledger      Avro and Protobuf, with and without a Schema Registry, and MySQL (Go, Spring and Python)
examples/reviews     HTTP service with MongoDB and S3 (Node.js)
examples/shipping    RabbitMQ and SQS (Node.js, Spring and Python)
examples/sensors     Consul (configuration and discovery) and CrateDB beside Postgres (Spring and Python)
examples/catalog     Redis, metrics, faults, restarts, a table of cases, a topic and an API of somebody else (Go)
examples/shop        Kafka Streams, exact objects, corrupt messages, invalid requests and Protobuf over HTTP (Spring)
examples/fleet       Consul (keys from a file), CrateDB, MongoDB and Kafka together (Vert.x)
```

## License

[Apache License 2.0](LICENSE).
