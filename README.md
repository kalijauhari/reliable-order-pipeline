# reliable-order-pipeline

[![CI](https://github.com/kalijauhari/reliable-order-pipeline/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/kalijauhari/reliable-order-pipeline/actions/workflows/ci.yml)

An event-driven order pipeline: three Spring Boot services (order, payment, notification) talking through Kafka,
each with its own PostgreSQL database.

**The guarantee it demonstrates:** no event is lost and no side effect happens twice, even when a service is
killed mid-flow. Delivery is at-least-once, and the consumers make that safe, so the *effects* are effectively exactly-once.
Tests demonstrate it by `kill -9`-ing real service processes during a burst of orders.

Stack: Java 21, Spring Boot 3.4, Spring Kafka, PostgreSQL, Flyway, Testcontainers, Micrometer, Prometheus,
Grafana. Everything is free, open source and runs locally with Docker Compose.

- [Quick start](#quick-start) · [Architecture](#architecture) · [Reliability patterns](#reliability-patterns)
- [Design decisions](#design-decisions-and-tradeoffs) · [At scale](#what-id-change-at-scale) · [Testing](#testing)
- [Observability](#observability) · [Dead-letter admin](#inspecting-and-replaying-dead-lettered-messages)

## Quick start

Needs Docker only. Commands are PowerShell; on Linux/macOS use `curl` instead of `curl.exe` and `$id` works the
same way in bash with `id=$(...)` and `jq -r .id`.

```powershell
git clone https://github.com/kalijauhari/reliable-order-pipeline.git
cd reliable-order-pipeline
docker compose --profile apps up -d --build      # Kafka, PostgreSQL, Prometheus, Grafana + the 3 services
$id = (curl.exe -s -X POST localhost:8081/orders -H "Content-Type: application/json" --data "@docs/sample-order.json" | ConvertFrom-Json).id
curl.exe localhost:8081/orders/$id               # CREATED, then PAID or PAYMENT_FAILED within a second or two
```

The first build downloads Maven dependencies and takes a few minutes. The payment simulator declines 20% of
payments (`PAYMENT_FAILURE_RATE`, 0 to 1). Stop everything with `docker compose --profile apps down`
(add `-v` to delete the data too).

| What | Where |
|---|---|
| order-service / payment-service / notification-service | `localhost:8081` / `8082` / `8083` (`/actuator/health`) |
| Grafana dashboard "Order pipeline reliability" | <http://localhost:3000> (admin / admin) |
| Prometheus targets | <http://localhost:9090/targets> |
| PostgreSQL (databases `orders`, `payments`, `notifications`) | `localhost:5433`, user and password `pipeline` |

### Run the published images

CI builds and pushes the three images to GitHub Container Registry on every push to `main` that passes the tests,
tagged with the commit SHA and `latest` (`ghcr.io/kalijauhari/reliable-order-pipeline/<service>`). Without
`--build`, Compose pulls them, so nothing is compiled locally:

```powershell
docker compose --profile apps up -d              # pulls the GHCR images if they are not already local
docker compose --profile apps pull               # refresh to the newest published build
IMAGE_TAG=<commit-sha> docker compose --profile apps up -d    # a specific build (bash; PowerShell: $env:IMAGE_TAG="<sha>")
```

If images with the same tag already exist locally (for example from `--build`), Compose uses those; run `pull`
to replace them.

### Run the services from source instead

For debugging, run the infrastructure in Compose and the services on the host (Java 21 and Maven required):

```powershell
docker compose up -d                              # infrastructure only
mvn clean install -DskipTests                     # 'clean' matters after changing events-common
mvn -pl order-service spring-boot:run             # terminal 1
mvn -pl payment-service spring-boot:run           # terminal 2
mvn -pl notification-service spring-boot:run      # terminal 3
```

Host-run and containerized services use the same ports, so run one or the other. Prometheus scrapes
`host.docker.internal:808x`, which reaches either. Inside the Compose network the services use `kafka:19092` and
`postgres:5432`; on the host they use `localhost:9092` and `localhost:5433`. Settings come from `KAFKA_BOOTSTRAP_SERVERS`,
`DB_URL`, `DB_USER` and `DB_PASSWORD`.

**PostgreSQL is published on host port 5433, not 5432.** A PostgreSQL installed on the host usually owns 5432, and
host-run services would connect to it instead of the container and fail with
`password authentication failed for user "pipeline"` (SQL state 28P01). Find the owner with
`Get-NetTCPConnection -LocalPort 5432 -State Listen`. Override the port with `POSTGRES_HOST_PORT`.

## Architecture

Services never call each other. They exchange events through Kafka; each owns its database. Every service that
publishes an event writes it to an **outbox table** in the same transaction as its own data.

```mermaid
flowchart LR
    client([Client]) -- "POST /orders" --> oapi

    subgraph OS["order-service :8081"]
        oapi["REST API"]
        opub["Outbox publisher"]
        ocons["Payment-event consumer"]
    end
    subgraph PS["payment-service :8082"]
        pcons["order.created consumer"]
        ppub["Outbox publisher"]
    end
    subgraph NS["notification-service :8083"]
        ncons["Payment-event consumer"]
    end

    odb[("orders DB<br/>orders, outbox_events,<br/>processed_messages")]
    pdb[("payments DB<br/>payments, outbox_events,<br/>processed_messages")]
    ndb[("notifications DB<br/>notifications,<br/>processed_messages")]

    t1{{"order.created"}}
    t2{{"payment.completed<br/>payment.failed"}}
    d1{{"order.created.DLT"}}
    d2{{"payment.completed.DLT<br/>payment.failed.DLT"}}

    oapi -- "one transaction:<br/>order + outbox row" --> odb
    odb -- "unsent rows<br/>FOR UPDATE SKIP LOCKED" --> opub
    opub -- "acks=all, idempotent producer" --> t1
    t1 --> pcons
    pcons -- "one transaction: marker +<br/>payment + outbox row" --> pdb
    pdb -- "unsent rows" --> ppub
    ppub --> t2
    t2 --> ocons
    t2 --> ncons
    ocons -- "marker + status change" --> odb
    ncons -- "marker + notification" --> ndb

    pcons -. "retries exhausted" .-> d1
    ocons -. "retries exhausted" .-> d2
    ncons -. "retries exhausted" .-> d2
```

Each service has its own consumer group, so every service receives every event it subscribes to. Topics have 3
partitions and are keyed by order ID, so all events of one order stay in order. The dead-letter topics are
inspected and replayed through [`/admin/dlt`](#inspecting-and-replaying-dead-lettered-messages).

### One order, happy path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant O as order-service
    participant K as Kafka
    participant P as payment-service
    participant N as notification-service

    C->>O: POST /orders
    O->>O: DB tx: insert order (CREATED) + outbox row
    O-->>C: 201 Created
    O->>K: outbox poller publishes order.created, then marks row sent
    K->>P: order.created
    P->>P: DB tx: processed_messages + payment + outbox row
    P->>K: outbox poller publishes payment.completed or payment.failed
    K->>O: payment event
    O->>O: DB tx: marker + status PAID or PAYMENT_FAILED
    K->>N: payment event
    N->>N: DB tx: marker + notification row, log "sent"
```

The `201` is returned as soon as the order and its outbox row are committed. It does not wait for Kafka, so
orders are accepted even while Kafka is down.

### One order, payment-service killed mid-flow

```mermaid
sequenceDiagram
    autonumber
    participant K as Kafka
    participant P as payment-service
    participant DB as payments DB

    K->>P: order.created (offset 7)
    P->>DB: BEGIN, marker, payment, outbox row
    Note over P: kill -9 before COMMIT
    Note over DB: transaction rolled back, nothing stored
    Note over K: offset 7 never committed, the session expires after 10 s
    P->>K: restarted instance rejoins the group
    K->>P: order.created (offset 7) again
    P->>DB: BEGIN, marker, payment, outbox row, COMMIT
    P->>K: commit offset 7
    Note over P,DB: If the crash had come after COMMIT but before the offset commit,<br/>the redelivery hits the marker (ON CONFLICT DO NOTHING, 0 rows) and is skipped.
```

Either way, the order ends up with exactly one payment and one result event. A crash of order-service's publisher
between "Kafka accepted the event" and "row marked sent" re-publishes the event; the payment-service marker
discards the copy.

## Reliability patterns

Each pattern below says what it guarantees and, just as important, what it does not.

### 1. Transactional outbox

**Problem:** "save the order, then publish an event" is two writes to two systems; a crash between them loses the
event or publishes one for an order that was never saved. **Solution:** write the event to an `outbox_events`
table in the same database transaction as the business data. A poller (every 500 ms, batch of 50) publishes
unsent rows, waits for the broker acknowledgement (5 s timeout), and marks them sent. Any failure rolls the batch
back, so the rows stay unsent and are retried.

- **Guarantees:** if the order is committed, its event is eventually published, even if Kafka was down at
  request time or the service crashes. Delivery is *at-least-once*.
- **Does not guarantee:** exactly-once publishing (a crash after Kafka accepts a record but before the commit
  re-publishes it, so consumers must deduplicate), low latency (polling adds up to the poll interval), or any
  cleanup: sent rows are kept forever.

### 2. `SELECT ... FOR UPDATE SKIP LOCKED`

The poller claims its batch with this query. A second publisher instance skips rows the first has locked instead
of waiting or publishing them too, so several instances can run safely and share the work.

- **Guarantees:** concurrent publishers never claim the same row at the same time, and none blocks on another.
- **Does not guarantee:** global ordering. Two instances take different batches in parallel, so events of
  *different* orders may be published out of order. Per-order ordering holds here only because each order has one
  event per topic. It also holds a transaction open while it waits for Kafka, so a slow broker means long
  transactions.

### 3. Idempotent consumer, in one transaction

Each consumer inserts a `processed_messages` row for the event ID, applies its business change, and (in payment)
writes its own outbox row, all in one database transaction. A failure anywhere rolls all of it back, so a
redelivery starts from a clean slate.

- **Guarantees:** a redelivered or replayed event changes nothing the second time. A second line of defence is a
  natural key per effect (`payments.order_id`, `notifications(order_id, type)`), which also catches the same
  order arriving under a *different* event ID. Both cases are tested.
- **Does not guarantee:** protection for side effects outside the database. The notification "send" here is a log
  line plus a row. A real email or a call to a payment provider made before the commit could happen twice if the
  process dies right after it. That needs a provider-side idempotency key (see [at scale](#what-id-change-at-scale)).
  The `processed_messages` table also grows without bound.

### 4. `ON CONFLICT DO NOTHING` with a row-count check

The marker insert is `INSERT ... ON CONFLICT (event_id) DO NOTHING`; zero affected rows means "already
processed". It does not catch a unique-violation exception: in PostgreSQL a failed statement aborts the whole
transaction, so the consumer could not continue after catching it.

- **Guarantees:** a duplicate is detected without an exception, even when two copies race. The second insert waits
  for the first transaction, then sees the conflict. If the first one rolls back, the second proceeds, which is
  correct.
- **Does not guarantee:** anything beyond equal keys. Two *different* events that mean the same thing are only
  caught by the natural-key constraints above, and the marker says nothing about whether the stored effect is
  still right.

### 5. Retries with backoff, then a dead-letter topic

A failing record is retried on the consumer thread with exponential backoff (4 retries: 1 s, 2 s, 4 s, 8 s, capped
at 30 s). When retries are exhausted, the original bytes and an error header are published to `<topic>.DLT` and
the offset is committed, so one bad message cannot block the partition forever. Unparseable events skip the retries
and go straight to the DLT. An event for an unknown order is retried and then dead-lettered like any other
failure.

- **Guarantees:** a poison message is preserved, not dropped or looped on forever, and ordering within a partition
  is kept (later records wait).
- **Does not guarantee:** that the pipeline keeps flowing during retries. These are *blocking* retries, so a
  failing record stalls its partition for about 15 s. The retry count lives in memory and starts over after a
  restart. Nothing reads the DLT automatically; an alert on `pipeline_consumer_dead_lettered_total` is up to you.

### 6. Dead-letter inspection and replay

`GET /admin/dlt` lists the messages that this service's own consumer group dead-lettered, and
`POST /admin/dlt/replay` publishes one back to its original topic with its original key and bytes (see
[below](#inspecting-and-replaying-dead-lettered-messages)). Replay is safe because consumers are idempotent.

- **Guarantees:** a message that failed because of a bug or an outage can be re-run once the cause is fixed, and
  replaying it twice has no extra effect.
- **Does not guarantee:** removal (Kafka cannot delete one message, so replayed messages stay listed), fixing the
  cause, or security: the endpoints are unauthenticated and meant for localhost only.

## Design decisions and tradeoffs

| Decision | Why | Tradeoff |
|---|---|---|
| Outbox poller, not CDC (Debezium) | One moving part fewer; easy to read and test | Polling latency and DB load; needs cleanup |
| Choreography: services react to events | No central coordinator; services stay independent | The flow is only visible in the event trail; no saga timeout for a payment that never answers |
| One database per service | No shared tables, so services can change independently | No cross-service transactions; consistency is eventual |
| Shared `events-common` module (envelope, codec, outbox, error handling) | One implementation of each reliability pattern, tested once | Services are coupled to one library version; see [at scale](#what-id-change-at-scale) |
| Events carry `eventId`, `correlationId`, `schemaVersion` | Dedupe key, tracing across services (it is in every log line's MDC), room to evolve | `schemaVersion` is carried but there is only one version so far |
| Blocking retries on the consumer thread | Keeps per-order ordering and is simple | Stalls the partition while a record retries; retry topics scale better |
| Order status is an enum with checked transitions (`CREATED`, `PAID`, `PAYMENT_FAILED`) | A late or duplicate payment event cannot move an order backwards | Invalid transitions are rejected and counted, not repaired |
| `acks=all` and an idempotent producer; offsets committed only after processing | No acknowledged event is lost; broker-side retries cannot duplicate | `acks=all` only matters with replicas, and local Kafka has one broker |
| Cooperative-sticky rebalancing, `session.timeout.ms=10s`, graceful shutdown | Un-moved partitions keep processing during a rebalance; a killed consumer is replaced in about 10 s | A GC pause longer than 10 s triggers an unnecessary rebalance |
| notification-service has no outbox | It stores a notification and emits nothing, so there is nothing to publish atomically | If it ever emits events, it needs one |
| Simulated payments | Keeps the project free and offline | No real provider semantics (timeouts, unknown outcomes) |

## What I'd change at scale

- **Schema registry instead of the shared module.** Publish event schemas (Avro or Protobuf) to a registry with
  compatibility rules, and let each service generate its own classes. That removes the library coupling and
  makes `schemaVersion` enforceable.
- **Multi-broker Kafka with replication.** Replication factor 3 and `min.insync.replicas=2`, so `acks=all`
  actually protects against losing a broker. Today's single broker proves the code path, not the durability.
- **Real payment-provider idempotency keys.** Send the order or event ID as the provider's idempotency key, so a
  crash between "charge" and "commit" cannot charge twice. Handle "unknown outcome" by querying the provider.
- **Authenticate the admin endpoints.** Put `/admin/dlt` behind authentication and authorization, or move it to
  an internal admin tool, and audit replays.
- **Partition and consumer scaling.** Raise partitions (3 now) and run one consumer per partition. Partitions are
  keyed by order ID, so ordering per order survives. Size `max.poll.interval.ms` against the slowest handler and
  add lag-based autoscaling.
- **Outbox cleanup and archival.** Delete or archive sent rows on a schedule (or partition the table by time) and
  expire old `processed_messages` rows beyond the longest possible redelivery window.
- **Non-blocking retries and DLT alerting.** Move to retry topics so a failing record does not stall its
  partition, and alert on the DLT counter and on outbox lag.
- **CDC for the outbox.** Debezium tails the write-ahead log, removes polling latency and takes load off the
  database.

## Testing

```powershell
mvn verify    # everything below; needs Docker (about 11 minutes locally)
```

| Layer | Runs against | What it proves |
|---|---|---|
| Unit tests (`*Test`) | nothing external | Order status transitions, payment simulator, event codec, topic naming, correlation ID handling, retry counting, per-service processing logic |
| Module integration tests (`*IT`) | Testcontainers: real Kafka and PostgreSQL | Outbox atomicity and rollback, the send timeout, `SKIP LOCKED` between two publishers, duplicate events and duplicate orders are skipped, a rollback undoes marker, effect and outbox row together, retries then DLT, poison messages go to the DLT, DLT list and replay, metrics endpoint |
| End-to-end and failure injection (`e2e-tests`) | Testcontainers Kafka and PostgreSQL plus the **real packaged services as separate processes** | The behaviours in the table below |

| End-to-end test | What it proves |
|---|---|
| `OrderFlowIT` | Without failures every order is paid or declined, notified once, and the correlation ID reaches every service. |
| `CrashRecoveryIT` | Each service in turn is `kill -9`-ed during a burst of 100 orders, then restarted. Every acknowledged order ends up with exactly one payment and one notification, consistent across all three databases, and nothing is dead-lettered. |
| `RedeliveryIT` | Every event of a finished order is published again, unchanged and under a new `eventId`. Nothing changes. |
| `PoisonMessageIT` | Unparseable messages in every partition, and a payment event for an unknown order, land in the dead-letter topics with their original bytes; healthy orders queued behind them still complete. |
| `DeadLetterReplayIT` | An order whose payment processing is made to fail ends up dead-lettered; after the fault is removed, replaying it completes the order. Replaying it again is skipped as a duplicate. |
| `MetricsIT` | The key metrics exist on every service and move when events flow: processed counts rise, the outbox drains to zero, a redelivered event bumps the duplicate counter, and an unknown-order event moves the retry and dead-letter counters. |

Run one e2e class with `mvn -pl e2e-tests verify "-Dit.test=CrashRecoveryIT"` (after `mvn clean install -DskipTests`,
because it launches the jars the other modules built). Service logs of an e2e run are in
`e2e-tests/target/e2e-logs/`.

**Mutation checks.** A passing test only means something if it fails when the code is wrong. By hand, I broke the
guard each key test claims to protect, confirmed the test failed, and restored the code:

- Removed the `processed_messages` check in payment-service and in notification-service: the duplicate-event tests failed.
- Committed the Kafka offset before processing in the payment listener: `CrashRecoveryIT` failed for payment-service.
- Disabled the retry counter increment: `MetricsIT` failed (`expected 2.0 but was 0.0`).
- Removed the guard that skips Spring's back-off probe: `ConsumerRetryMetricsTest` failed.

This was done manually, once per guard. There is no automated mutation tool such as PIT in the build.

**What the tests cannot catch:**

- **Broker and database failures.** Tests kill the *services*. Killing Kafka or PostgreSQL is only checked by hand
  (the Kafka-down screenshot below), not automatically.
- **Replication.** The test broker is a single node, so `acks=all`, the idempotent producer and leader changes are
  exercised but not under real replication or network partitions.
- **Real providers and real scale.** Payments are simulated, and the tests run tens or hundreds of orders, not
  sustained load, so throughput limits, lag and long-running memory behaviour are untested.
- **Timing assumptions.** Awaits use generous timeouts (60 s) to avoid flakiness, which would also hide a recovery that has become slow.
- **Operations.** Rolling upgrades, schema migrations under load, disk-full and clock skew are not covered.

## Observability

Every service exposes Prometheus metrics at `/actuator/prometheus`, tagged with `application`. Grafana
provisions the dashboard **Order pipeline reliability** from `docker/grafana`.

![Dashboard during a 100-order burst](docs/dashboard.png)

*Happy path: a 100-order burst (paced by a PowerShell curl loop, not a service limit) flows through all three services with no retries or dead letters. The small duplicate-skip blip is the idempotency guard absorbing redelivery.*

![Outbox panels while Kafka is down](docs/outbox-kafka-down.png)

*Kafka stopped, 10 orders accepted: outbox unsent rows rise to 10 and the oldest row ages to about 15 s. When Kafka
returns, both drain to 0 and every order completes.*

To reproduce the second screenshot while the stack is running:

```powershell
docker compose stop kafka
1..10 | ForEach-Object { curl.exe -s -o NUL -X POST localhost:8081/orders -H "Content-Type: application/json" --data "@docs/sample-order.json" }
docker compose start kafka        # the outbox drains within a few seconds
```

| Panel | Metric | Meaning |
|---|---|---|
| Messages processed / s | `spring_kafka_listener_seconds_count{result="success"}` | Records each service's listener handled without error (Spring Kafka's own timer). Includes duplicates, which are handled by skipping them. |
| Duplicates skipped / s | `orders_payment_events_duplicate_total`, `payments_events_duplicate_total`, `notifications_events_duplicate_total` and the `*_orders_duplicate_total` variants | Redelivered or replayed events the idempotent consumers ignored: same `eventId`, or same order with a new `eventId`. |
| Retries / s | `pipeline_consumer_retries_total` | Retries scheduled by the consumer error handler after a failed attempt. A retry is counted when it is scheduled, not when it succeeds. |
| Dead-lettered messages | `pipeline_consumer_dead_lettered_total{topic}` | Records published to a dead-letter topic after retries ran out. Resets when the service restarts. |
| Outbox lag | `pipeline_outbox_oldest_unsent_age_seconds` | Age of the oldest outbox row not yet published, measured with the database clock. Growing lag means the publisher is stuck or Kafka is unreachable. Only order-service and payment-service have an outbox. |
| Outbox unsent rows | `pipeline_outbox_unsent` | Outbox rows waiting to be published. |

## Inspecting and replaying dead-lettered messages

Every service exposes two endpoints for the dead-letter topics (`order.created.DLT`, `payment.completed.DLT`,
`payment.failed.DLT`). A service lists and replays only the messages **its own consumer group** dead-lettered,
so use the port of the service that failed (order 8081, payment 8082, notification 8083).

```powershell
curl.exe "localhost:8082/admin/dlt?limit=100"      # oldest first: topic, partition, offset, key, value, error
curl.exe -X POST "localhost:8082/admin/dlt/replay?topic=order.created.DLT&partition=0&offset=3"
```

Replay publishes the original key and bytes to the topic the message came from. Typical workflow: read the
`error` field, fix the cause, replay. Things to know:

- **Local-only and unauthenticated.** Do not expose these endpoints beyond localhost. Set
  `DLT_ADMIN_ENABLED=false` (`pipeline.dlt-admin.enabled`) anywhere they could be reached by others.
- **Replays are repeatable.** A replayed message stays in the dead-letter topic and is still listed; replaying it
  again publishes it again. That is harmless because the second copy is recognised by its `eventId` and skipped.
- **Other services see the replay too.** It goes to the original topic, so every consumer group receives it
  and the ones that already handled it skip it as a duplicate.
- Only the pipeline's dead-letter topics can be read; there is no way to read other topics through this API.

## Project layout

| Module | Contents |
|---|---|
| `events-common` | Event envelope and codec, outbox, idempotency helper, consumer error handling and DLT, DLT admin, metrics (auto-configured) |
| `order-service`, `payment-service`, `notification-service` | The three services, each with a `Dockerfile` |
| `e2e-tests` | Failure-injection and end-to-end tests; must stay last in the build |
| `docker/`, `docker-compose.yml` | Prometheus and Grafana provisioning, PostgreSQL init script, the Compose stack |
| `.github/workflows/ci.yml` | Build and test on every push and pull request; publish images on `main` |
