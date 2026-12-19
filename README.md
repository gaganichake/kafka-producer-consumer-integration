# Kafka Java Demo

A pair of Spring Boot microservices that show how to build a reliable event pipeline on Apache Kafka. The **producer**
exposes a REST API that validates *event reservation* messages and publishes them to Kafka. The **consumer** reads them
in a horizontally scaled consumer group and handles them with deduplication, retries, a circuit breaker and a
dead-letter queue (DLQ).

```
              HTTP POST                    test-topic (9 partitions, key = eventId)
 client ───────────────▶  producer  ─────────────────────────────────────────────▶  consumer group "group-A"
                         (port 8080)        3-broker KRaft Kafka cluster             ├─ consumer-A1    ┐
                                                                                     ├─ consumer-A2    ├─▶ Redis (dedup)
                                                                                     └─ consumer-A3    ┘
                                                                                              │ on failure
                                                                                              ▼
                                                                                          dlq-topic
```

## Features

### Producer (`producer/`)

- **REST ingestion:** `POST /api/v1/messages` takes a JSON reservation.
- **Schema validation:** each payload is checked against `src/main/resources/schema.json` (JSON Schema). Invalid
  payloads get a `400` response and are not published.
- **Ordered, keyed publishing:** each message uses its `eventId` as the record key, so all reservations for one event go
  to the same partition, in order.
- **Exactly-once production:** the producer uses idempotence, `acks=all`, `max.in.flight.requests.per.connection=1` and
  Kafka transactions (`KafkaTemplate.executeInTransaction`) with a unique transactional ID prefix per instance.
- **Avro model:** `schema.avsc` is compiled into `demo.kafka.models.Reservation` at build time. `POST /api/v1/messages`
  accepts Avro JSON or binary single-record payloads with `application/avro`, converts them to JSON, validates them, and
  publishes them.

### Consumer (`consumer/`)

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
    - *Time limiter:* 2 s timeout.
- **Dead-letter queue:** messages that fail are published to `dlq-topic` in a transaction (one transactional ID prefix
  per container).
- **Plain-client example:** `StandardMessageConsumer` shows a hand-written `KafkaConsumer` poll loop with in-memory
  deduplication; it is available for manual use and is not started with the Spring listener.

### Infrastructure (`docker-compose.yml`)

- A Kafka 3.7.2 cluster in **KRaft mode** (no ZooKeeper): 3 controllers and 3 brokers, replication factor 3, 9
  partitions by default.
- Redis 7 for the deduplication store.
- Three consumer containers. Templates for more groups (`group-B`, `group-C`) are included but commented out.

## Tech stack

Java 17 · Spring Boot 3.4 · Spring Kafka · Spring Cloud Circuit Breaker (Resilience4j) · Spring Data Redis · Apache Avro
1.12 · networknt JSON Schema Validator · Gradle 8 · Docker Compose · JUnit 5, Mockito, WireMock, REST Assured

## Project layout

```
kafka-java-demo/
├── docker-compose.yml        # Kafka cluster + Redis + 3 consumer instances
├── run-docker-compose.sh     # Command cheat-sheet for the cluster setup
├── run-docker-single.sh      # Command cheat-sheet for a single broker + console tools
├── producer/
│   ├── src/main/java/demo/kafka/producer/
│   │   ├── controller/MessageController.java   # REST endpoint
│   │   ├── service/MessageProducer.java        # Transactional publishing
│   │   └── config/KafkaProducerConfig.java
│   └── src/main/resources/   # application.yml, schema.json, schema.avsc
└── consumer/
    ├── src/main/java/demo/kafka/consumer/
    │   ├── service/MessageConsumer.java        # @KafkaListener with dedup, retry, CB, DLQ
    │   ├── service/StandardMessageConsumer.java# Plain KafkaConsumer poll loop
    │   ├── service/ReservationService.java      # HTTP client for a downstream API
    │   └── config/                             # Kafka + Resilience4j config
    └── src/main/resources/   # application.yml, schema.json, schema.avsc
```

## Prerequisites

- JDK 17
- Docker with Compose v2 (BuildKit enabled, which is the default in recent Docker versions)
- `curl` for manual testing

## Getting started

### 1. Start Kafka, Redis and the consumers

```bash
docker compose up --build     # first run, or after code changes
docker compose up             # later runs, reusing the built images
docker compose ps
```

Brokers are published on the host at `localhost:19092`, `localhost:29092` and `localhost:39092`. Redis is on
`localhost:6379`.

### 2. Create the topics

`test-topic` gets 9 partitions from the broker default. Create it, and the DLQ topic, before you send traffic:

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
  -d @producer/src/test/resources/request_payload.json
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

### 5. Inspect the cluster

```bash
docker exec --workdir /opt/kafka/bin -it broker-1 sh

# Partition assignment and lag for each consumer group
./kafka-consumer-groups.sh --bootstrap-server localhost:9092 --all-groups --all-topics --describe

# Read the dead-letter queue
./kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic dlq-topic --from-beginning
```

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

### 6. Stop

```bash
docker compose stop     # stop the containers
docker compose down     # stop and remove the containers (named volumes are kept)
docker compose down -v  # also delete the Kafka and Redis data
```

## API reference

### `POST /api/v1/messages`

|                    |                                                                         |
|--------------------|-------------------------------------------------------------------------|
| Content-Type       | `application/json` or `application/avro`                                |
| Success            | `200 OK`, request body echoed back as JSON                              |
| Validation failure | `400 Bad Request`, `{"id":"001","message":"Schema validation failed."}` |

Request body (validated against `schema.json`):

| Field           | Type    | Required | Notes                                                                               |
|-----------------|---------|----------|-------------------------------------------------------------------------------------|
| `reservationId` | number  | yes      | Deduplication key on the consumer side; must be > 0                                 |
| `eventId`       | number  | yes      | Kafka record key (sets the partition); must be > 0                                  |
| `name`          | object  | yes      | `firstName`, `lastName` required; `middleName` optional                             |
| `address`       | object  | yes      | `line_1`, `city`, `stateCode`, `zipCode`, `countryCode` required; `line_2` optional |
| `email`         | string  | yes      | `email` format                                                                      |
| `phone`         | string  | yes      | E.164-style: `^\+?[1-9]\d{1,14}$`                                                   |
| `age`           | integer | no       | ≥ 0                                                                                 |
| `sites`         | array   | yes      | Each item needs `site`, `date` (`YYYY-MM-DD`), `startTime`, `endTime` (integers)    |

## Configuration

Both services use `src/main/resources/application.yml`. Any property can be overridden with a Spring Boot environment
variable, which is how `docker-compose.yml` sets each consumer instance:

| Variable                                  | Default                                                                              | Purpose                                                  |
|-------------------------------------------|--------------------------------------------------------------------------------------|----------------------------------------------------------|
| `SPRING_KAFKA_CONSUMER_BOOTSTRAP_SERVERS` | `localhost:9092`                                                                     | Brokers the consumer reads from                          |
| `SPRING_KAFKA_PRODUCER_BOOTSTRAP_SERVERS` | `localhost:9092` (consumer) / `localhost:19092,29092,39092` (producer)               | Brokers for publishing (the DLQ, in the consumer's case) |
| `SPRING_KAFKA_CONSUMER_GROUP_ID`          | `group-A`                                                                            | Consumer group                                           |
| `SPRING_KAFKA_CONSUMER_CLIENT_ID`         | `A1`                                                                                 | Client ID for each instance                              |
| `SPRING_KAFKA_LISTENER_CONCURRENCY`       | `3`                                                                                  | Listener threads per instance                            |
| `SPRING_KAFKA_TOPIC_NAME`                 | `test-topic`                                                                         | Topic the consumer listens to                            |
| `SPRING_DATA_REDIS_HOST` / `_PORT`        | `localhost` / `6379`                                                                 | Deduplication store                                      |
| `RESERVATION_URL`                         | `http://localhost:8080/api/reservation` locally; `http://host.docker.internal:8080/api/reservation` in Compose | Downstream API endpoint                                  |

**Sizing rule:** instances × concurrency should be ≤ the partition count. With 3 × 3 = 9 threads on 9 partitions, each
thread owns exactly one partition. Extra threads sit idle.

### Scaling patterns

- **Load balancing (same group ID):** add more `group-A` services. Kafka splits the partitions between them, and each
  message is processed once by the group.
- **Broadcast (different group IDs):** uncomment `consumer-B*` / `consumer-C*` in `docker-compose.yml`. Each group
  gets its own full copy of every message.

## Building and testing

```bash
# Build a service (generates the Avro classes, then compiles)
cd producer && ./gradlew build
cd consumer && ./gradlew build

# Build Docker images on their own
cd producer && ./build-docker-image.sh   # kafka-producer:latest (linux/amd64)
cd consumer && ./build-docker-image.sh   # kafka-consumer:latest

# Run the tests
./gradlew test
```

| Test                                            | What it covers                                                            |
|-------------------------------------------------|---------------------------------------------------------------------------|
| `producer/.../MessageControllerTest`            | Controller unit test with a mocked `MessageProducer`                      |
| `producer/.../MessageControllerRestAssuredTest` | HTTP-level test against a **running** producer on port 8080 (needs Kafka) |
| `consumer/.../MessageControllerWireMockTest`    | `ReservationService` against a WireMock stub on port 8080                  |

## Single-broker sandbox

`run-docker-single.sh` is a cheat-sheet for one KRaft broker on `localhost:9092`, used with Kafka's console producer and
consumer. It is handy for trying offsets, partitions and `--from-beginning` without any Java code. Run its commands one
at a time; it is not meant to run as a single script.

## Known limitations

- **`processAndJoin` is a placeholder** for the planned join between the reservation and payment streams.
