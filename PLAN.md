# Development Plan: Kafka Java Example

## Overview

Build a runnable Java example project that demonstrates the official `org.apache.kafka:kafka-clients` library against a local Kafka broker. The project covers three scenarios from `PROMPT.md`:

1. **Producer** — keyed records with delivery callback, `acks=all`, flush/close on exit.
2. **Consumer** — manual offset commits (`enable.auto.commit=false`), `commitSync()` after processing, graceful shutdown via `wakeup()`.
3. **Kafka Streams** — filter + transform snippet (`orders` → `created-orders`).

Code lives under `src/java/`; the broker lives under `src/kafka/`; `docker-compose.yaml` at the repo root wires both together.

## Directory layout (target)

```
kafka-java-example/
├── PLAN.md
├── PROMPT.md
├── README.md
├── LICENSE
├── .gitignore
├── docker-compose.yaml
├── src/
│   ├── java/
│   │   ├── Dockerfile            # OpenJDK 17 build image
│   │   ├── pom.xml               # Maven: kafka-clients 4.4.0 (+ kafka-streams 4.4.0)
│   │   ├── src/
│   │   │   └── main/java/com/example/kafka/
│   │   │       ├── OrderProducerExample.java
│   │   │       ├── OrderConsumerExample.java
│   │   │       └── OrderStreamExample.java
│   │   └── README.md             # build/run instructions
│   └── kafka/
│       ├── Dockerfile            # apache/kafka broker image
│       ├── config/
│       │   └── server.properties # broker listener/advertised listeners
│       └── README.md             # broker startup notes
```

## src/java — Java client

### 1. Maven project (`src/java/pom.xml`)
- Group/artifact: `com.example:kafka-java-example`, version `1.0.0`
- Java 17, Maven compiler source/target `17`
- Dependencies:
  - `org.apache.kafka:kafka-clients:4.4.0`
  - `org.apache.kafka:kafka-streams:4.4.0`
- Build plugin: `maven-compiler-plugin` set to Java 17
- Packaging: `jar`; classes compiled to `target/classes`

### 2. `OrderProducerExample.java` (`com.example.kafka.producer`)
- `BOOTSTRAP_SERVERS_CONFIG` = `localhost:9092`
- `KEY_SERIALIZER_CLASS_CONFIG` / `VALUE_SERIALIZER_CLASS_CONFIG` = `StringSerializer`
- `ACKS_CONFIG` = `all`
- Sends 5 keyed records to topic `orders` (`order-1` … `order-5`)
- Delivery callback prints `key/topic/partition/offset` on success, error on failure
- `producer.flush()` before try-with-resources close

### 3. `OrderConsumerExample.java` (`com.example.kafka.consumer`)
- Same bootstrap/serializer (deserializer) config
- `GROUP_ID_CONFIG` = `order-processor-group`
- `AUTO_OFFSET_RESET_CONFIG` = `earliest`
- `ENABLE_AUTO_COMMIT_CONFIG` = `false`
- Subscribes to `orders`
- Poll loop (500 ms), processes each `ConsumerRecord`, then `commitSync()`
- Shutdown hook calls `consumer.wakeup()` and joins main thread
- Catches `WakeupException`, final `commitSync()` + `consumer.close()` in `finally`

### 4. `OrderStreamExample.java` (`com.example.kafka.streams`)
- `APPLICATION_ID_CONFIG` = `order-router-app`
- Bootstrap `localhost:9092`, default String serdes
- StreamsBuilder stream `orders` → `.filter(CREATED)` → `.mapValues(toUpperCase)` → `.to(created-orders)`
- `KafkaStreams` start, `CountDownLatch` await, shutdown hook closes streams

## src/kafka — Kafka broker

### 1. Dockerfile (`src/kafka/Dockerfile`)
- `FROM apache/kafka` (latest, consistent with Kafka 4.4.0 client)

### 2. Config (`src/kafka/config/server.properties`)
- `listeners=PLAINTEXT://0.0.0.0:9092`
- `advertised.listeners=PLAINTEXT://localhost:9092`
- `num.network.threads`, `num.io.threads`, `socket.request.max.bytes` defaults
- `log.dirs=/var/lib/kafka/data`
- `offsets.topic.replication.factor=1`, `transaction.state.log.replication.factor=1` (single-node dev)
- `group.initial.rebalance.delay.ms=0`

### 3. docker-compose.yaml (repo root)
- `java` service: build `./src/java`, depends_on `kafka`
- `kafka` service: build `./src/kafka`, ports `9092:9092`

## Phases

| Phase | Work | Deliverable |
|-------|------|-------------|
| 1 | Scaffold Maven project + Dockerfiles + compose | `src/java/pom.xml`, `src/kafka/Dockerfile`, `docker-compose.yaml` |
| 2 | Implement Producer example | `OrderProducerExample.java` |
| 3 | Implement Consumer example | `OrderConsumerExample.java` |
| 4 | Implement Streams example | `OrderStreamExample.java` |
| 5 | Add broker config + docs | `src/kafka/config/server.properties`, READMEs |
| 6 | Verify: compile, container build, end-to-end run | `mvn -f src/java/pom.xml compile`; `docker compose up`; produce/consume |

## Verification

- Compile: `mvn -f src/java/pom.xml clean compile`
- Start stack: `docker compose up --build` (broker on `localhost:9092`)
- Run producer: sends 5 orders, confirms delivery metadata
- Run consumer: reads orders, manual commits, exits cleanly on SIGTERM
- Run streams: filters CREATED orders into `created-orders`

## Notes

- Broker and clients both target Kafka `4.4.0` (latest as of October 2026).
- Serializers/deserializers are `StringSerializer`/`StringDeserializer`; JSON payloads are plain strings.
- Single-broker dev config uses replication factor 1.
- No secrets or credentials are hardcoded; all configs are local `localhost:9092`.
