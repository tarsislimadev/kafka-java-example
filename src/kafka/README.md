# Kafka container

Runs a single Apache Kafka broker (image `apache/kafka`) for local development.

## Project layout

```
src/kafka/
├── Dockerfile
├── README.md
└── config/
    └── server.properties
```

## Configuration (`config/server.properties`)

- `listeners=PLAINTEXT://0.0.0.0:9092`
- `advertised.listeners=PLAINTEXT://localhost:9092`
- `offsets.topic.replication.factor=1` (single-node dev)
- `transaction.state.log.replication.factor=1`
- `group.initial.rebalance.delay.ms=0`

## Start

From the repository root, together with the Java service:

```sh
docker compose up --build
```

The broker listens on `localhost:9092`.

## Notes

- Single-broker development configuration; replication factor is 1.
- No authentication is enabled (dev only).
