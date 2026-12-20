# Kafka Producer Consumer Integration

Three Spring Boot microservices that show how to build a reliable event pipeline on Apache Kafka. The **producer**
exposes a REST API that validates *event reservation* messages and publishes them to Kafka. The **consumer** reads them
in a horizontally scaled consumer group and handles them with deduplication, retries, a circuit breaker and a
dead-letter queue (DLQ). The **archival service** reads the same topic in a second consumer group and stores a copy of
every reservation in an H2 database.

```
              HTTP POST                    test-topic (9 partitions, key = eventId)
 client ───────────────▶  producer  ──────────────────────┬──────────────────────▶  consumer group "group-A"
                       (8082, 8083)  3-broker KRaft Kafka │                          ├─ consumer-A1    ┐
                                                          │                          ├─ consumer-A2    ├─▶ Redis (dedup)
                                                          │                          └─ consumer-A3    ┘
                                                          │                               │ on failure
                                                          │                               ▼
                                                          │                           dlq-topic
                                                          │
                                                          └──────────────────────▶  consumer group "group-B"
                                                                                     └─ consumer-B1 (archival) ─▶ H2 archive
                                                                                               │ on failure
                                                                                               ▼
                                                                                       archival-dlq-topic
```

Each consumer group gets its own copy of every message, so the reservation consumers and the archival service work
independently: one can be down or slow without affecting the other.

## Features

### Producer (`../producer`)

- **REST ingestion:** `POST /api/v1/messages` takes a JSON reservation.
- **Schema validation:** each payload is checked against `src/main/resources/reservation.json` (JSON Schema). Invalid
  payloads get a `400` response and are not published.
- **Ordered, keyed publishing:** each message uses its `eventId` as the record key, so all reservations for one event go
  to the same partition, in order.
- **Exactly-once production:** the producer uses idempotence, `acks=all`, `max.in.flight.requests.per.connection=1` and
  Kafka transactions (`KafkaTemplate.executeInTransaction`) with a unique transactional ID prefix per instance.
- **Avro model:** `reservation.avsc` is compiled into `demo.kafka.models.Reservation` at build time.
  `POST /api/v1/messages`
  accepts Avro JSON or binary single-record payloads with `application/avro`, converts them to JSON, validates them, and
  publishes them.

### Consumer (`../consumer`)

- **Scalable consumer group:** Docker Compose runs three instances in `group-A`, each with 3 listener threads. Together
  they cover all 9 partitions.
- **Exactly-once consumption:** auto-commit is off, `isolation.level=read_committed` and acknowledgment is manual. An
  offset is committed only after the message is processed or sent to the DLQ.
- **Redis deduplication:** each `reservationId` is stored as a key with the value `duplicate reservation id`, using
  `SETNX` and a 24-hour TTL. A repeated `reservationId` is dropped and its offset committed. See
  [View Redis data](#view-redis-data).
- **Validation:** messages are checked against the same JSON Schema, and `eventId` and `reservationId` must be positive.
- **Resilience4j:**
    - *Retry:* 3 attempts, 1 s apart, on `IOException` or `TimeoutException`. `InvalidDataException` is not retried.
    - *Circuit breaker:* opens when 50% of the last 5 calls fail, stays open for 30 s, then lets 1 trial call through.
    - *Time limiter:* 10 s timeout, longer than the whole retry budget (3 attempts × 2 s HTTP timeout + 2 × 1 s wait).
- **Dead-letter queue:** messages that fail are published to `dlq-topic` in a transaction (one transactional ID prefix
  per container).
- **Plain-client example:** `StandardMessageConsumer` shows a hand-written `KafkaConsumer` poll loop with in-memory
  deduplication; it is available for manual use and is not started with the Spring listener.

### Archival service (`../archival-service`)

A proof of concept that archives a copy of every reservation message to an H2 database.

- **Own consumer group:** it reads `test-topic` as `group-B`, so it receives every message, independently of
  `group-A`. Compose runs one instance (`consumer-B1`) with 9 listener threads, one for each partition.
- **Validation:** the same JSON Schema and positive-ID checks as the consumer.
- **Archive table:** each valid message becomes one row in `reservations`: the `reservationId` (primary key), the
  `eventId`, the message JSON, the Kafka topic, partition and offset it came from, and the time it was archived.
- **Idempotent without Redis:** a `reservationId` that is already archived is skipped and its offset committed, so
  redelivered or resent messages do not create a second row; the first copy is kept. It deliberately does not use the
  Redis dedup store: `group-A` writes every `reservationId` there, so this service would treat them all as duplicates.
- **Manual acknowledgment:** the offset is committed only after the row is saved.
- **Dead-letter topic:** failures are published to `archival-dlq-topic` by Spring Kafka's
  `DeadLetterPublishingRecoverer`, with the cause in `kafka_dlt-*` headers:
  - Invalid messages (schema, IDs) go there immediately, without retry.
  - A value that is not JSON at all goes there too, instead of blocking its partition (`ErrorHandlingDeserializer`).
  - Other errors, such as database failures, are retried twice, 1 s apart, first.
- **Persistent archive:** H2 stores the data in a file (`/data/archive` in the `archive_data` volume under Compose,
  `data/` in the archival-service repo when run locally), so it survives restarts. See [View archived data](#view-archived-data).

### Infrastructure (`docker-compose.yml`)

- A Kafka 3.7.2 cluster in **KRaft mode** (no ZooKeeper): 3 controllers and 3 brokers, replication factor 3, 9
  partitions by default. Controllers and brokers keep their data in named volumes (`/var/lib/kafka/data`), so topics,
  messages and consumer offsets survive `docker compose down`; `docker compose down -v` deletes them.
- Redis 7 for the deduplication store.
- Two producer containers, three consumer containers (`group-A`) and one archival container (`group-B`).

## Tech stack

Java 17 · Spring Boot 3.4 · Spring Kafka · Spring Cloud Circuit Breaker (Resilience4j) · Spring Data Redis · Spring Data
JPA · H2 · Apache Avro 1.12 · networknt JSON Schema Validator · Gradle 8 · Docker Compose · JUnit 5, Mockito, WireMock,
REST Assured, Spring Kafka Test (embedded Kafka)

## Project layout

The system is split across four Git repositories. This one, `kafka-producer-consumer-integration`, holds only what runs
them together. Clone all four side by side; `docker-compose.yml` builds each service from its sibling folder
(`../producer`, `../consumer`, `../archival-service`).

```
<workspace>/
├── kafka-producer-consumer-integration/   # this repo
│   ├── docker-compose.yml                 # Kafka cluster + Redis + producers, consumers and the archival service (built from source)
│   ├── docker-compose.registry.yml        # Same stack, pulling prebuilt images from a registry
│   ├── run-docker-compose.sh              # Command cheat-sheet for the cluster setup
│   └── run-docker-single.sh               # Command cheat-sheet for a single broker + console tools
├── producer/                              # REST API that validates and publishes reservations
├── consumer/                              # group-A: dedup, retry, circuit breaker, DLQ
└── archival-service/                      # group-B: archives every reservation to H2
```

```bash
mkdir kafka-workspace && cd kafka-workspace
git clone https://github.com/gaganichake/kafka-producer-consumer-integration.git
git clone https://github.com/gaganichake/producer.git
git clone https://github.com/gaganichake/consumer.git
git clone https://github.com/gaganichake/archival-service.git
cd kafka-producer-consumer-integration
```

See each service's own README for its code layout, configuration and tests.

## Prerequisites

- JDK 17
- Docker with Compose v2 (BuildKit enabled, which is the default in recent Docker versions)
- `curl` for manual testing

## Getting started

### 1. Start Kafka, Redis, the producers and the consumers

```bash
docker compose up --build     # first run, or after code changes
docker compose up             # later runs, reusing the built images
docker compose ps
```

Brokers are published on the host at `localhost:19092`, `localhost:29092` and `localhost:39092`. Redis is on
`localhost:6379`, and the archival service's H2 console is on `localhost:8084`. The archival service waits for the
brokers' healthchecks, like the producers.

#### Alternative: run prebuilt images from a registry (POC)

`docker-compose.registry.yml` replaces the three services' `build:` with images pulled from a registry, so you don't
need the sibling repos to run the stack. `publish-images.sh` builds the images from the sibling repos and pushes them to
a local registry on `localhost:5001` (port 5000 is taken by macOS AirPlay):

```bash
./publish-images.sh                                                  # build + push to localhost:5001
docker compose -f docker-compose.yml -f docker-compose.registry.yml up
```

Set `REGISTRY` and `TAG` to use another registry or version, for example
`REGISTRY=ghcr.io/<owner> TAG=1.0.0`. Each image is also pushed with its repo's short commit hash as a tag.

### 2. Create the topics

`test-topic` gets 9 partitions and replication factor 3 from the cluster defaults, which are set on both the controllers
(they apply them in KRaft mode) and the brokers. Create it, and the DLQ topic, before you send traffic:

```bash
docker exec --workdir /opt/kafka/bin -it broker-1 sh
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic test-topic
./kafka-topics.sh --bootstrap-server localhost:9092 --create --topic dlq-topic
```

### 3. Access the producer

Two producer containers run as part of Docker Compose, available on host ports `8082` and `8083`. Both connect to the
brokers over the internal Docker network. Compose starts the producers only after all three
brokers pass their healthchecks, because the producers initialize Kafka transactions at startup. Brokers and producers
restart automatically on failure.

```bash
docker compose logs -f producer-1 producer-2
```

The repository does not include a downstream API implementation. Set `RESERVATION_URL` to a reachable endpoint before
sending messages; the Compose default uses host port `8080`.

### 4. Send a message

```bash
curl -i -X POST http://localhost:8082/api/v1/messages \
  -H 'Content-Type: application/json' \
  -d @../producer/src/test/resources/reservation_payload.json
```

The second producer is available at `http://localhost:8083/api/v1/messages`.

A valid payload returns `200 OK` with the message echoed back. An invalid one returns:

```json
{
  "id": "001",
  "message": "Schema validation failed."
}
```

To see which consumer instance handled the message, use
`docker compose logs -f consumer-A1 consumer-A2 consumer-A3`. Send the same `reservationId` twice to see the
deduplication warning. The consumers POST each reservation to the configured downstream API. Set `RESERVATION_URL` to
an API reachable from the containers; requests that fail after retry are sent to `dlq-topic`.

The archival service gets its own copy of the same message. Watch it with `docker compose logs -f consumer-B1`: a new
reservation logs `Archived reservation #...`, and a repeated one logs `... is already archived`.

### 5. Inspect the cluster

```bash
docker exec --workdir /opt/kafka/bin -it broker-1 sh

# Partition assignment and lag for each consumer group
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --all-topics --describe

# Read the dead-letter queue
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic dlq-topic --from-beginning

# Read the archival service's dead-letter topic, with the failure reason in the headers
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic archival-dlq-topic --from-beginning \
  --property print.headers=true
```

`archival-dlq-topic` is created automatically the first time the archival service sends a record to it.

### View Redis data

The consumers keep one Redis key per processed reservation:

| | |
|---|---|
| Key | the `reservationId`, e.g. `516843` |
| Value | `duplicate reservation id` |
| Type | string |
| TTL | 24 hours (86400 s) from the first time the reservation was processed |

Redis runs with `--appendonly yes` and stores its data in the `redis_data` volume (`/data`), so keys survive
container restarts, crashes and recreation. `docker compose down -v` deletes them.

Keys written before the value changed still hold `processed` until they expire. The new value appears only after the
consumer image is rebuilt (`docker compose up -d --build consumer-A1 consumer-A2 consumer-A3`).

Use `redis-cli` inside the Redis container (the container is `redis-db`, the Compose service is `redis-service`):

```bash
# Open an interactive shell
docker exec -it redis-db redis-cli

# Or run single commands from the host
docker exec redis-db redis-cli DBSIZE          # number of stored reservation IDs
docker exec redis-db redis-cli --scan          # list all keys (SCAN, safe on large data sets)
docker exec redis-db redis-cli GET 516843      # value for one reservation
docker exec redis-db redis-cli TTL 516843      # seconds until it expires (-2 = not stored)
docker exec redis-db redis-cli EXISTS 516843   # 1 if the reservation was already processed
```

To make a reservation processable again (for example, to replay it from the DLQ), delete its key:

```bash
docker exec redis-db redis-cli DEL 516843
```

Port `6379` is also published on the host, so a desktop client such as RedisInsight or TablePlus can connect to
`localhost:6379` with no password.

### View archived data

The archival service serves the H2 web console at <http://localhost:8084/h2-console>. Log in with:

|           |                                                                                       |
|-----------|---------------------------------------------------------------------------------------|
| JDBC URL  | `jdbc:h2:file:/data/archive` (Compose) or `jdbc:h2:file:./data/archive` (run locally) |
| User name | `sa`                                                                                  |
| Password  | *(empty)*                                                                             |

The console runs inside the service, so it can open the database file while the service is using it. Some queries:

```sql
-- Latest archived reservations, with their Kafka position
SELECT reservation_id, event_id, topic, kafka_partition, kafka_offset, archived_at
FROM reservations
ORDER BY archived_at DESC;

-- The full message of one reservation
SELECT reservation_json FROM reservations WHERE reservation_id = 720100;

-- How many reservations each event has
SELECT event_id, COUNT(*) FROM reservations GROUP BY event_id;
```

The console can run any SQL, so it accepts only local connections by default. Compose allows remote connections
(`H2_CONSOLE_ALLOW_OTHERS=true`) because requests reach the container through the Docker network, and publishes the
port on `127.0.0.1` only, so other machines cannot reach it.

To archive a reservation again, delete its row (`DELETE FROM reservations WHERE reservation_id = 720100;`) and resend
it. To rebuild the whole archive from the topic, stop the service, delete the `archive_data` volume and reset the
`group-B` offsets to the earliest:

```bash
docker compose rm -sf consumer-B1
docker volume rm kafka-producer-consumer-integration_archive_data
docker exec broker-1 /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 \
  --group group-B --topic test-topic --reset-offsets --to-earliest --execute
docker compose up -d consumer-B1
```

### 6. Stop

```bash
docker compose stop     # stop the containers
docker compose down     # stop and remove the containers (named volumes are kept)
docker compose down -v  # also delete the Kafka, Redis and archive data
```

## API reference

### `POST /api/v1/messages`

|                    |                                                                         |
|--------------------|-------------------------------------------------------------------------|
| Content-Type       | `application/json` or `application/avro`                                |
| Success            | `200 OK`, request body echoed back as JSON                              |
| Validation failure | `400 Bad Request`, `{"id":"001","message":"Schema validation failed."}` |

Request body (validated against `reservation.json`):

| Field           | Type    | Required | Notes                                                                               |
|-----------------|---------|----------|-------------------------------------------------------------------------------------|
| `reservationId` | number  | yes      | Dedup key in the consumer, primary key in the archive; must be > 0                  |
| `eventId`       | number  | yes      | Kafka record key (sets the partition); must be > 0                                  |
| `name`          | object  | yes      | `firstName`, `lastName` required; `middleName` optional                             |
| `address`       | object  | yes      | `line_1`, `city`, `stateCode`, `zipCode`, `countryCode` required; `line_2` optional |
| `email`         | string  | yes      | `email` format                                                                      |
| `phone`         | string  | yes      | E.164-style: `^\+?[1-9]\d{1,14}$`                                                   |
| `age`           | integer | no       | ≥ 0                                                                                 |
| `sites`         | array   | yes      | Each item needs `site`, `date` (`YYYY-MM-DD`), `startTime`, `endTime` (integers)    |

## Configuration

Each service uses its own `src/main/resources/application.yml`. Any property can be overridden with a Spring Boot
environment variable, which is how `docker-compose.yml` sets each instance:

| Variable                                  | Default                                                                                                        | Purpose                                                  |
|-------------------------------------------|----------------------------------------------------------------------------------------------------------------|----------------------------------------------------------|
| `SPRING_KAFKA_CONSUMER_BOOTSTRAP_SERVERS` | `localhost:9092`                                                                                               | Brokers the consumer reads from                          |
| `SPRING_KAFKA_PRODUCER_BOOTSTRAP_SERVERS` | `localhost:9092` (consumer) / `localhost:19092,29092,39092` (producer)                                         | Brokers for publishing (the DLQ, in the consumer's case) |
| `SPRING_KAFKA_CONSUMER_GROUP_ID`          | `group-A` (consumer) / `group-B` (archival)                                                                    | Consumer group                                           |
| `SPRING_KAFKA_CONSUMER_CLIENT_ID`         | `A1` (consumer) / `B1` (archival)                                                                              | Client ID for each instance                              |
| `SPRING_KAFKA_LISTENER_CONCURRENCY`       | `3`                                                                                                            | Listener threads per instance                            |
| `SPRING_KAFKA_TOPIC_NAME`                 | `test-topic`                                                                                                   | Topic the consumer listens to                            |
| `SPRING_DATA_REDIS_HOST` / `_PORT`        | `localhost` / `6379`                                                                                           | Deduplication store                                      |
| `RESERVATION_URL`                         | `http://localhost:8080/api/reservation` locally; `http://host.docker.internal:8080/api/reservation` in Compose | Downstream API endpoint                                  |
| `SERVER_PORT`                             | `8081` (consumer) / `8084` (archival)                                                                          | HTTP port when run outside Docker                        |
| `ARCHIVE_DB_URL`                          | `jdbc:h2:file:./data/archive` (`jdbc:h2:file:/data/archive` in Compose)                                        | Archival service database                                |
| `H2_CONSOLE_ALLOW_OTHERS`                 | `false` (`true` in Compose)                                                                                    | Let the H2 console accept non-local connections          |
| `ARCHIVAL_DLQ_TOPIC`                      | `archival-dlq-topic`                                                                                           | Archival service's dead-letter topic                     |

**Sizing rule:** within one group, instances × concurrency should be ≤ the partition count. With 3 × 3 = 9 threads on 9
partitions, each thread owns exactly one partition. Extra threads sit idle. The archival group uses 1 × 9.

### Scaling patterns

- **Load balancing (same group ID):** add more `group-A` services. Kafka splits the partitions between them, and each
  message is processed once by the group.
- **Broadcast (different group IDs):** the archival service (`group-B`) is an example. Each group gets its own full
  copy of every message, so a new group should have its own purpose, logic and data store.

## Building and testing

```bash
# Build a service (producer and consumer generate the Avro classes first)
(cd ../producer && ./gradlew build)
(cd ../consumer && ./gradlew build)
(cd ../archival-service && ./gradlew build)

# Build Docker images on their own
(cd ../producer && ./build-docker-image.sh)           # kafka-producer:latest (linux/amd64)
(cd ../consumer && ./build-docker-image.sh)           # kafka-consumer:latest
(cd ../archival-service && ./build-docker-image.sh)   # archival-service:latest

# Run the tests (from inside a service repo)
./gradlew test
```

| Test                                            | What it covers                                                                               |
|-------------------------------------------------|----------------------------------------------------------------------------------------------|
| `producer/.../MessageControllerTest`            | Controller unit test with a mocked `MessageProducer`                                         |
| `producer/.../KafkaProducerConfigTest`          | Producer configuration                                                                       |
| `producer/.../MessageControllerRestAssuredTest` | HTTP-level test of the producer on a random port; needs the Compose brokers running          |
| `consumer/.../MessageControllerWireMockTest`    | `ReservationService` against a WireMock stub on a random port                                |
| `archival-service/.../ArchivalIntegrationTest`  | The whole service against embedded Kafka and in-memory H2: archive, duplicate, DLQ, non-JSON |

## Single-broker sandbox

`run-docker-single.sh` is a cheat-sheet for one KRaft broker on `localhost:9092`, used with Kafka's console producer and
consumer. It is handy for trying offsets, partitions and `--from-beginning` without any Java code. Run its commands one
at a time; it is not meant to run as a single script.

## Known limitations

- **`processAndJoin` is a placeholder** for the planned join between the reservation and payment streams.
