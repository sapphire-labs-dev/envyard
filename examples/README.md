# Envyard examples

Each folder is a workspace of its own, with its services, their contracts and its scenarios (`flows/*.flowyard`).
All of them need only Docker, kind and kubectl: each service is built with its Dockerfile, so Maven, Go, Node.js and
Python run inside Docker.

| Folder | What it shows |
|---|---|
| `request-reply` | An HTTP request that waits for its reply over Kafka, with workers that have no port (Go) |
| `catalog` | Scenarios with many steps: Redis, metrics, faults, restarts, a table of cases, files in the container, and a topic and an API of somebody else (Go) |
| `acme` | 5 Spring Boot services with Kafka, Postgres and Redis, mocks from the contracts, SQL checks, `@reset` |
| `reviews` | One service with MongoDB and S3 (Node.js) |
| `ledger` | Avro and Protobuf messages, with and without a Schema Registry, and MySQL (Go, Spring and Python) |
| `shipping` | RabbitMQ and SQS (Node.js, Spring and Python) |
| `sensors` | Consul and CrateDB beside Postgres (Spring and Python) |
| `shop` | Two services reading one topic, one with Kafka Streams; exact objects, corrupt messages, requests that are wrong on purpose, what has to stay, and Protobuf over HTTP |
| `fleet` | Consul, CrateDB, MongoDB and Kafka together (Vert.x) |

Start with `request-reply`:

```bash
cd request-reply
envyard check                # the scenarios against the contracts; no cluster
envyard test --local all     # creates the cluster, builds the services and runs the scenarios
envyard ui                   # the same from the browser
envyard down                 # deletes the cluster
```
