package com.example.payment;

import com.example.avro.OrderCreated;       // Avro class generated from the order schema
import com.example.avro.PaymentResult;      // Avro class for the payment result event
import com.example.avro.PaymentStatus;      // Enum representing SUCCESS / FAILED status

import org.apache.kafka.clients.consumer.ConsumerRecord;   // Represents a single consumed Kafka message
import org.apache.kafka.clients.producer.ProducerRecord;   // Represents a message to be sent to Kafka
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;

import java.util.HashMap;
import java.util.Map;

/**
 * ==========================================================
 * 🧠 KafkaConfig — Core configuration for producer + consumer
 * ==========================================================
 *
 * This class defines:
 *  1. A KafkaTemplate (producer) to publish PaymentResult messages.
 *  2. A KafkaListenerContainerFactory (consumer) to listen for OrderCreated messages.
 *
 * Think of this as setting up both the "ear" (consumer) and the "mouth" (producer)
 * for the Payment microservice.
 */
@Configuration
class KafkaConfig {

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrap;

    @Value("${spring.kafka.properties.schema.registry.url}")
    private String registryUrl;


    /**
     * ==========================================================
     * 📨 Kafka Producer (for publishing PaymentResult events)
     * ==========================================================
     */
    @Bean
    public KafkaTemplate<String, Object> paymentTemplate() {
        Map<String, Object> props = new HashMap<>();
        props.put("bootstrap.servers", bootstrap);
        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
        props.put("value.serializer", "io.confluent.kafka.serializers.KafkaAvroSerializer");
        props.put("schema.registry.url", registryUrl);

        ProducerFactory<String, Object> pf = new DefaultKafkaProducerFactory<>(props);
        return new KafkaTemplate<>(pf);
    }


    /**
     * ==========================================================
     * 👂 Kafka Consumer — using ConcurrentKafkaListenerContainerFactory
     * ==========================================================
     *
     * ⚙️ What this factory actually *is*:
     *  - It builds and manages **KafkaListenerContainer** instances behind the scenes.
     *  - Each @KafkaListener method gets its own container (a managed thread or thread pool)
     *    that connects to Kafka and delivers messages to your listener method.
     *
     * 💡 "Concurrent" means it supports multiple threads per listener group
     *    (i.e., it can process multiple Kafka partitions in parallel).
     *
     * Think of it like this:
     *  - You define one listener method (your ear)
     *  - This factory decides how many "ears" (threads) to create,
     *    how they subscribe, fetch, poll, acknowledge, commit offsets, etc.
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, Object> kafkaListenerContainerFactory() {

        // 1️⃣ Basic consumer configuration properties
        Map<String, Object> props = new HashMap<>();

        // Location of Kafka brokers
        props.put("bootstrap.servers", bootstrap);

        // How to convert message key bytes → Java String
        props.put("key.deserializer", StringDeserializer.class);

        // How to convert message value bytes → Avro Java Object
        props.put("value.deserializer", io.confluent.kafka.serializers.KafkaAvroDeserializer.class);

        // Link to Schema Registry for Avro deserialization
        props.put("schema.registry.url", registryUrl);

        // Important: enables use of generated Avro classes (e.g. OrderCreated)
        // instead of generic Avro records
        props.put("specific.avro.reader", "true");

        /**
         * ==========================================
         * 2️⃣ Create the Listener Container Factory
         * ==========================================
         *
         * This factory is the "blueprint" used by @KafkaListener
         * to build actual Kafka consumer containers at runtime.
         *
         * Each container:
         *   - Opens a Kafka consumer connection
         *   - Polls for messages
         *   - Hands them off to your @KafkaListener method
         *   - Manages thread lifecycle, offset commits, error handling, etc.
         */
        ConcurrentKafkaListenerContainerFactory<String, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        /**
         * ==========================================
         * 3️⃣ Attach a ConsumerFactory
         * ==========================================
         *
         * The ConsumerFactory tells Spring how to actually create
         * `KafkaConsumer` objects with the above properties.
         *
         * Without this, Spring wouldn’t know how to deserialize
         * keys/values or connect to Kafka.
         */
        factory.setConsumerFactory(new org.springframework.kafka.core.DefaultKafkaConsumerFactory<>(props));

        /**
         * ==========================================
         * 4️⃣ Configure Container Behavior
         * ==========================================
         */

        // If a topic doesn't exist, don't crash the app.
        // Very useful for local testing or dynamic topic creation.
        factory.getContainerProperties().setMissingTopicsFatal(false);

        // Controls how many concurrent threads will consume from partitions.
        // Default is 1 — meaning one thread consuming all partitions assigned to this instance.
        // Setting higher (e.g., 3) allows parallel processing if your topic has ≥ 3 partitions.
        // Example: factory.setConcurrency(3);
        //
        // In real apps:
        // - concurrency ≤ number of partitions
        // - helps scale message processing throughput.
        factory.setConcurrency(1);

        // Optional: define what to do on errors, retries, etc.
        // Example: factory.setCommonErrorHandler(new DefaultErrorHandler(...));
        // You can attach a Dead Letter Queue (DLQ) here as well.

        // Optional: control acknowledgment mode (auto/manual)
        // Example: factory.getContainerProperties().setAckMode(AckMode.MANUAL);
        // Manual mode gives you control to commit offsets after successful processing.

        /**
         * ==========================================
         * 5️⃣ Return Factory to Spring Context
         * ==========================================
         *
         * Now, whenever Spring sees an @KafkaListener annotation,
         * it automatically uses this factory to:
         *   - build the background consumer threads
         *   - configure them with these deserializers
         *   - subscribe to topics
         *   - deliver messages to the listener method
         */
        return factory;
    }
}



/**
 * ==========================================================
 * 💳 OrderConsumer — The Payment Processor
 * ==========================================================
 */
@org.springframework.stereotype.Component
public class OrderConsumer {

    private static final Logger log = LoggerFactory.getLogger(OrderConsumer.class);

    private final KafkaTemplate<String, Object> template;

    public OrderConsumer(KafkaTemplate<String, Object> template) {
        this.template = template;
    }

    @Value("${app.topic.order}")
    private String orderTopic;     // e.g., "order.v1"

    @Value("${app.topic.payment}")
    private String paymentTopic;   // e.g., "payment.v1"


    /**
     * ==========================================================
     * 🧾 Kafka Listener — React to new orders
     * ==========================================================
     *
     * Each instance of this service (same groupId) gets assigned
     * different partitions of the topic for parallel consumption.
     */
    @KafkaListener(
            topics = "#{@environment.getProperty('app.topic.order')}",
            groupId = "payment-service"
    )
    public void onOrder(ConsumerRecord<String, Object> record) {
        Object value = record.value();
        if (!(value instanceof OrderCreated)) {
            log.warn("Unexpected payload type: {}", value == null ? null : value.getClass());
            return;
        }

        OrderCreated order = (OrderCreated) value;

        log.info("PaymentService received order: id={} symbol={} qty={} price={}",
                order.getOrderId(), order.getSymbol(), order.getQty(), order.getPrice());

        // Basic rule: if total < 10,000 → success; otherwise fail
        double total = order.getQty() * order.getPrice();
        PaymentStatus status = total < 10000 ? PaymentStatus.SUCCESS : PaymentStatus.FAILED;
        String reason = status == PaymentStatus.SUCCESS ? null : "Amount exceeds limit";

        // Build PaymentResult Avro object
        PaymentResult result = PaymentResult.newBuilder()
                .setOrderId(order.getOrderId())
                .setStatus(status)
                .setReason(reason)
                .build();

        // Send PaymentResult to payment topic
        template.send(new ProducerRecord<>(paymentTopic, order.getOrderId(), result));
        log.info("✅ Published PaymentResult for {} => {}", order.getOrderId(), status);
    }
}
