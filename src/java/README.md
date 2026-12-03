# Java container

Builds the Kafka Java client examples using OpenJDK 17 and the `org.apache.kafka:kafka-clients` 4.4.0 library.

## Project layout

```
src/java/
├── Dockerfile
├── pom.xml
├── README.md
└── src/
    └── main/java/com/example/kafka/
        ├── producer/OrderProducerExample.java
        ├── consumer/OrderConsumerExample.java
        └── streams/OrderStreamExample.java
```

## Build

From the repository root:

```sh
mvn -f src/java/pom.xml clean compile
```

## Run

Requires a running Kafka broker at `localhost:9092` (see `src/kafka` and `docker-compose.yaml`).

Producer:

```sh
mvn -f src/java/pom.xml exec:java \
  -Dexec.mainClass=com.example.kafka.producer.OrderProducerExample
```

Consumer:

```sh
mvn -f src/java/pom.xml exec:java \
  -Dexec.mainClass=com.example.kafka.consumer.OrderConsumerExample
```

Streams:

```sh
mvn -f src/java/pom.xml exec:java \
  -Dexec.mainClass=com.example.kafka.streams.OrderStreamExample
```

Alternatively, build a fat jar and run with `java -cp`.

## Notes

- All examples connect to `localhost:9092`.
- Serializers/deserializers use `StringSerializer`/`StringDeserializer`.
- JSON payloads are carried as plain strings.
