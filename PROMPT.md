Here are practical Java examples using the official `org.apache.kafka:kafka-clients` library (Apache Kafka `4.4.0` is the latest release as of October 2026): a **Producer** with delivery callbacks, a **Consumer** with manual offset commits and clean shutdown, and a **Kafka Streams** filter/transform snippet.

---

### 1. Maven Dependency

Add `kafka-clients` to your `pom.xml` (adjust the version to match your broker/client target):

```xml
<dependency>
    <groupId>org.apache.kafka</groupId>
    <artifactId>kafka-clients</artifactId>
    <version>4.4.0</version>
</dependency>

```

---

### 2. Producer Example (Keyed Records + Callback)

Using a non-null key routes records with the same key to the same partition so per-key ordering is preserved. Always flush and close the producer on exit so buffered batches are sent and sockets aren't leaked.

```java
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringSerializer;

import java.util.Properties;

public class OrderProducerExample {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        // Wait for all in-sync replicas to acknowledge writes
        props.put(ProducerConfig.ACKS_CONFIG, "all");

        String topic = "orders";

        try (KafkaProducer<String, String> producer = new KafkaProducer<>(props)) {
            for (int i = 1; i <= 5; i++) {
                String orderId = "order-" + i;
                String payload = "{\"id\":\"" + orderId + "\",\"status\":\"CREATED\"}";

                ProducerRecord<String, String> record = new ProducerRecord<>(topic, orderId, payload);

                producer.send(record, (metadata, exception) -> {
                    if (exception != null) {
                        System.err.println("Failed to send " + orderId + ": " + exception.getMessage());
                        return;
                    }
                    System.out.printf("Sent key=%s to %s [partition=%d, offset=%d]%n",
                            orderId, metadata.topic(), metadata.partition(), metadata.offset());
                });
            }
            producer.flush();
        }
    }
}

```

---

### 3. Consumer Example (Manual Commit + Graceful Shutdown)

Disabling auto-commit (`enable.auto.commit=false`) and calling `commitSync()` after processing ensures offsets aren't marked complete before your business logic finishes. Registering a shutdown hook to call `consumer.wakeup()` lets the poll loop exit cleanly.

```java
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.errors.WakeupException;
import org.apache.kafka.common.serialization.StringDeserializer;

import java.time.Duration;
import java.util.List;
import java.util.Properties;

public class OrderConsumerExample {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(ConsumerConfig.GROUP_ID_CONFIG, "order-processor-group");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);
        Thread mainThread = Thread.currentThread();

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            consumer.wakeup();
            try {
                mainThread.join();
            } catch (InterruptedException ignored) {
                Thread.currentThread().interrupt();
            }
        }));

        try {
            consumer.subscribe(List.of("orders"));

            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(500));
                if (records.isEmpty()) {
                    continue;
                }

                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("Consumed key=%s value=%s [partition=%d, offset=%d]%n",
                            record.key(), record.value(), record.partition(), record.offset());
                }

                consumer.commitSync();
            }
        } catch (WakeupException ignored) {
            // Expected during shutdown
        } finally {
            try {
                consumer.commitSync();
            } finally {
                consumer.close();
            }
        }
    }
}

```

---

### 4. Bonus: Kafka Streams Filter & Transform

If you want stateless or stateful stream processing directly in Java rather than managing a raw `KafkaConsumer` loop, add `org.apache.kafka:kafka-streams` (`4.4.0`):

```java
import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.StreamsConfig;
import org.apache.kafka.streams.kstream.KStream;

import java.util.Properties;
import java.util.concurrent.CountDownLatch;

public class OrderStreamExample {
    public static void main(String[] args) {
        Properties props = new Properties();
        props.put(StreamsConfig.APPLICATION_ID_CONFIG, "order-router-app");
        props.put(StreamsConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        props.put(StreamsConfig.DEFAULT_KEY_SERDE_CLASS_CONFIG, Serdes.String().getClass());
        props.put(StreamsConfig.DEFAULT_VALUE_SERDE_CLASS_CONFIG, Serdes.String().getClass());

        StreamsBuilder builder = new StreamsBuilder();
        KStream<String, String> orders = builder.stream("orders");

        orders
                .filter((key, value) -> value != null && value.contains("\"CREATED\""))
                .mapValues(String::toUpperCase)
                .to("created-orders");

        CountDownLatch latch = new CountDownLatch(1);
        KafkaStreams streams = new KafkaStreams(builder.build(), props);

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            streams.close();
            latch.countDown();
        }));

        streams.start();
        try {
            latch.await();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}

```

---

### Quick Tuning Reference

| Concern | Key Config | Typical Choice |
| --- | --- | --- |
| **Write durability** | `acks` (`ProducerConfig.ACKS_CONFIG`) | `"all"` for critical events; `"1"` or `"0"` only if occasional loss is acceptable |
| **Long record processing** | `max.poll.interval.ms` / `max.poll.records` | Lower batch size or raise interval so slow processing doesn't trigger a rebalance |
| **New consumer start** | `auto.offset.reset` | `"earliest"` to read from the beginning when no offset exists; `"latest"` for only new records |

If you share your exact use case—such as Spring Kafka vs. plain `kafka-clients`, JSON/Avro serialization, transactional/exactly-once writes, or testing with Testcontainers—I can tailor the code to that setup.
