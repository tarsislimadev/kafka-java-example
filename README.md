# Kafka in Java

Practical examples using the official `org.apache.kafka:kafka-clients` library (Apache Kafka `4.4.0`).

## What's inside

Three runnable Java examples under `src/java/`:

| Example | What it does |
|---------|--------------|
| `OrderProducerExample` | Sends 5 keyed orders to the `orders` topic with delivery callbacks (`acks=all`) |
| `OrderConsumerExample` | Consumes from `orders` with manual offset commits and graceful shutdown |
| `OrderStreamExample` | Kafka Streams: filters `CREATED` orders and writes them to `created-orders` |

A Kafka broker is provided under `src/kafka/` and orchestrated with Docker Compose.

## Prerequisites

- [Maven](https://maven.apache.org/) (for the Java client)
- [Docker](https://www.docker.com/) and [Docker Compose](https://docs.docker.com/compose/) (for the broker)

## Run the stack

From the repository root:

```sh
docker compose up --build
```

This starts the Kafka broker on `localhost:9092` and builds the Java image.

## Run the examples

With the broker running, execute any example class:

```sh
# Producer
mvn -f src/java/pom.xml exec:java \
  -Dexec.mainClass=com.example.kafka.producer.OrderProducerExample

# Consumer
mvn -f src/java/pom.xml exec:java \
  -Dexec.mainClass=com.example.kafka.consumer.OrderConsumerExample

# Streams
mvn -f src/java/pom.xml exec:java \
  -Dexec.mainClass=com.example.kafka.streams.OrderStreamExample
```

Or compile first:

```sh
mvn -f src/java/pom.xml clean compile
```

## Project layout

```
kafka-java-example/
├── docker-compose.yaml   # Java client + Kafka broker
├── PROMPT.md             # Source examples reference
├── PLAN.md               # Development plan
├── src/
│   ├── java/             # Maven client project (OpenJDK 17)
│   │   ├── pom.xml
│   │   └── src/main/java/com/example/kafka/
│   │       ├── producer/OrderProducerExample.java
│   │       ├── consumer/OrderConsumerExample.java
│   │       └── streams/OrderStreamExample.java
│   └── kafka/            # Kafka broker container
│       ├── Dockerfile
│       └── config/server.properties
```

## License

[MIT](./LICENSE)
