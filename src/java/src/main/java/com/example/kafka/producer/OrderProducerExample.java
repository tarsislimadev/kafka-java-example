package com.example.kafka.producer;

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
