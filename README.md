# reliable-order-pipeline

An event-driven order pipeline (order, payment and notification services over Kafka) that demonstrates
reliability patterns: no lost messages and no duplicate side effects, even when services crash mid-flow.

| Service | Port | Database | Consumes | Publishes |
|---|---|---|---|---|
| order-service | 8081 | `orders` | `payment.completed`, `payment.failed` | `order.created` (via outbox) |
| payment-service | 8082 | `payments` | `order.created` | `payment.completed`, `payment.failed` (via outbox) |
| notification-service | 8083 | `notifications` | `payment.completed`, `payment.failed` | nothing |

Each service has its own Kafka consumer group (`order-service`, `payment-service`, `notification-service`),
so every service receives every event it subscribes to.

## Run it by hand

Requires Java 21, Maven and Docker.

```powershell
docker compose up -d                 # Kafka, PostgreSQL, Prometheus, Grafana
mvn install -DskipTests              # builds events-common, which the services depend on

mvn -pl order-service spring-boot:run          # terminal 1
mvn -pl payment-service spring-boot:run        # terminal 2
mvn -pl notification-service spring-boot:run   # terminal 3

curl.exe -X POST localhost:8081/orders -H "Content-Type: application/json" -d '{\"customerId\":\"c1\",\"amount\":19.99}'
curl.exe localhost:8081/orders/<id>      # CREATED, then PAID or PAYMENT_FAILED
```

The payment simulator declines 20% of payments by default; change it with `PAYMENT_FAILURE_RATE` (0 to 1).

### PostgreSQL runs on host port 5433, not 5432

Compose publishes PostgreSQL on **5433** (override with `POSTGRES_HOST_PORT`). A PostgreSQL installed
directly on the host usually owns 5432. The services then connect to that server instead of the container,
and fail with `password authentication failed for user "pipeline"` (SQL state 28P01) because the host server
has no such user. Check what owns a port with `Get-NetTCPConnection -LocalPort 5432 -State Listen`
(PowerShell) or `ss -ltnp | grep 5432` (Linux).

Check the database inside the container with:

```powershell
docker compose exec postgres psql -U pipeline -d orders -c "select 1"
```

Connection settings come from `DB_URL`, `DB_USER` and `DB_PASSWORD`; the defaults match `docker-compose.yml`.

## Run everything in containers

Each service has a multi-stage `Dockerfile` (build with Maven, run on a slim Temurin 21 JRE as a non-root user,
`-Xmx384m`, `HEALTHCHECK` on `/actuator/health`). The `apps` Compose profile runs all three on top of Kafka and
PostgreSQL:

```powershell
docker compose --profile apps up -d --build     # first build downloads dependencies, a few minutes
curl.exe -X POST localhost:8081/orders -H "Content-Type: application/json" -d '{\"customerId\":\"c1\",\"amount\":19.99}'
docker compose --profile apps down              # add -v to also delete the databases and Kafka data
```

Inside the Compose network the services use `kafka:19092` and `postgres:5432` (set through `KAFKA_BOOTSTRAP_SERVERS`
and `DB_URL`), not the `localhost:9092` / `localhost:5433` used by services run on the host. The containers publish
ports 8081-8083, the same as host-run services, so **stop host-run copies first** and Prometheus needs no change:
it scrapes `host.docker.internal:808x`, which reaches either kind.

Without `--profile apps`, `docker compose up` starts only the infrastructure, as before.

### Published images

Every push to `main` that passes the tests builds and pushes the three images to GitHub Container Registry as
`ghcr.io/kalijauhari/reliable-order-pipeline/<service>`, tagged with the commit SHA and `latest`. Pull requests
never publish. The job packages the commit without re-running the tests. To run a published build instead of a
local one: `IMAGE_TAG=<sha> docker compose --profile apps pull`, then `up -d` without `--build`.
## Tests

```powershell
mvn verify    # unit tests, plus integration tests against real Kafka and PostgreSQL (Testcontainers; needs Docker)
```

### End-to-end and failure-injection tests (`e2e-tests`)

The `e2e-tests` module runs the three packaged services as real operating-system processes against
Testcontainers Kafka and PostgreSQL, so tests can `kill -9` a service mid-flow. It only contains tests and runs
last in the build, because it launches the jars the other modules just packaged:

```powershell
mvn verify                                                            # whole build, including e2e-tests
mvn -pl e2e-tests verify "-Dit.test=CrashRecoveryIT"                  # one class; needs 'mvn install -DskipTests' first
```

| Test | What it proves |
|---|---|
| `OrderFlowIT` | Without failures every order is paid or declined, notified once, and the correlation ID reaches every service. |
| `CrashRecoveryIT` | Each service in turn is killed during a burst of 100 orders, then restarted. Every acknowledged order ends up with exactly one payment and one notification, consistent across all three databases, and nothing is dead-lettered. |
| `RedeliveryIT` | Every event of a finished order is published again, unchanged and under a new `eventId`. Nothing changes. |
| `PoisonMessageIT` | Unparseable messages in every partition, and a payment event for an unknown order, land in the dead-letter topics with their original bytes; healthy orders queued behind them still complete. |
| `DeadLetterReplayIT` | An order whose payment processing is made to fail ends up dead-lettered; after the fault is removed, replaying it completes the order. Replaying it again is skipped as a duplicate. |
| `MetricsIT` | The key metrics exist on every service and move when events flow: processed counts rise, the outbox drains to zero, a redelivered event bumps the duplicate counter, and an unknown-order event moves the retry and dead-letter counters. |

Service logs of the e2e run are in `e2e-tests/target/e2e-logs/`.

## Observability

Every service exposes Prometheus metrics at `/actuator/prometheus`, tagged with `application`. With the stack up
(`docker compose up -d`) and the services running on the host:

- Prometheus targets: <http://localhost:9090/targets> (all three should be `UP`)
- Grafana: <http://localhost:3000> (admin/admin) with the provisioned dashboard **Order pipeline reliability**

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
- **Replays are repeatable.** Kafka cannot delete a single message, so a replayed message stays in the
  dead-letter topic and is still listed; replaying it again publishes it again. That is harmless because the
  consumers are idempotent: the second copy is recognised by its `eventId` and skipped.
- **Other services see the replay too.** It goes to the original topic, so every consumer group receives it
  and the ones that already handled it skip it as a duplicate.
- Only the pipeline's dead-letter topics can be read; there is no way to read other topics through this API.

## Why notification-service has no outbox

The outbox pattern exists to publish an event atomically with a database write. notification-service is a
terminal consumer: it stores a notification and emits no further events, so there is nothing to publish.
Its idempotent-consumer transaction (the `processed_messages` marker plus the `notifications` row) is enough
to give each payment event exactly one effect.
