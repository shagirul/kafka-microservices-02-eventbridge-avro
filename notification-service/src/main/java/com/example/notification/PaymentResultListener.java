package com.example.notification;

// These two are Avro-generated Java classes from .avsc schema files.
// Think of .avsc as a “contract” (schema) describing the shape of a message.
import com.example.avro.PaymentResult;
import com.example.avro.PaymentStatus;

// Core Kafka + Spring imports
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.stereotype.Component;

// Confluent serializers/deserializers for Avro
import io.confluent.kafka.serializers.KafkaAvroDeserializer;
import io.confluent.kafka.serializers.AbstractKafkaAvroSerDeConfig;

import java.util.HashMap;
import java.util.Map;


/**
 * ================================
 *  KAFKA CONFIGURATION SECTION
 * ================================
 *
 * This defines how your service will CONNECT and LISTEN to Kafka topics.
 *
 * Analogy:
 *  - You are configuring a “radio receiver” (Consumer).
 *  - You specify the broadcast tower (bootstrap servers),
 *    what frequency (topic) to listen to,
 *    and how to decode the signal (deserializer).
 */
@Configuration
class KafkaConfig {

    // Address of Kafka brokers
    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrap;

    // Schema Registry (Confluent’s service that stores Avro schemas)
    @Value("${spring.kafka.properties.schema.registry.url}")
    private String registryUrl;


    /**
     * 🎯 Step 1: Create a Consumer Factory
     * ----------------------------------
     * Think of this as your "receiver factory" that knows:
     *   - where Kafka lives
     *   - how to decode messages
     *   - what type of data we expect
     *
     * Here we’re saying:
     *   key: String
     *   value: PaymentResult (Avro specific class)
     */
    @Bean
    public ConsumerFactory<String, PaymentResult> paymentResultConsumerFactory() {
        Map<String, Object> props = new HashMap<>();

        // Connect to Kafka brokers
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap);

        // Decode the key as a simple string
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        // Decode the value as Avro (Confluent format)
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, KafkaAvroDeserializer.class);

        // Tell deserializer where to fetch schema (like a contract for decoding)
        props.put(AbstractKafkaAvroSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, registryUrl);

        // Use specific class (PaymentResult.class) instead of GenericRecord
        props.put("specific.avro.reader", true);

        // Start reading from beginning of topic if no offset
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Let Kafka auto-commit offsets (so we don't manage manually)
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, true);

        return new DefaultKafkaConsumerFactory<>(props);
    }


    /**
     * 🎯 Step 2: Create Listener Container Factory
     * --------------------------------------------
     * This defines the "listening station" that uses the factory above.
     *
     * Analogy:
     *   - You tell Spring: use that receiver config,
     *     and start listening to the assigned topic(s).
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, PaymentResult> kafkaListenerContainerFactory() {
        ConcurrentKafkaListenerContainerFactory<String, PaymentResult> factory =
                new ConcurrentKafkaListenerContainerFactory<>();

        factory.setConsumerFactory(paymentResultConsumerFactory());

        // Prevent app crash if topic doesn’t exist yet
        factory.getContainerProperties().setMissingTopicsFatal(false);

        // One thread = one consumer instance
        factory.setConcurrency(1); // can increase for parallel processing

        return factory;
    }
}



/**
 * ================================
 *   KAFKA LISTENER SECTION
 * ================================
 *
 * This is the actual component that receives and handles messages.
 *
 * Analogy:
 *   - Think of this as your “radio listener”
 *   - When a new song (message) arrives,
 *     this listener reacts (logs, updates, etc.)
 */
@Component
public class PaymentResultListener {

    private static final Logger log = LoggerFactory.getLogger(PaymentResultListener.class);

    // Which topic to listen to (configured externally in application.yml)
    @Value("${app.topic.payment}")
    private String paymentTopic;


    /**
     * 🧭 The @KafkaListener is like saying:
     *     "Hey Spring, subscribe to this topic and call this method for every message."
     *
     * The method receives each Kafka record — both metadata and payload.
     */
    @KafkaListener(
            topics = "#{@environment.getProperty('app.topic.payment')}",
            groupId = "notification-service"
    )
    public void onPayment(org.apache.kafka.clients.consumer.ConsumerRecord<String, PaymentResult> record) {
        // Extract the Avro object from the record
        PaymentResult pr = record.value();

        if (pr != null) {
            // If payment succeeded
            if (pr.getStatus() == PaymentStatus.SUCCESS) {
                log.info("✅ Notification: payment SUCCESS for order {} (partition={}, offset={})",
                        pr.getOrderId(), record.partition(), record.offset());
            }
            // If payment failed
            else {
                log.info("❌ Notification: payment FAILED for order {} reason={} (partition={}, offset={})",
                        pr.getOrderId(), pr.getReason(), record.partition(), record.offset());
            }
        } else {
            // When Kafka sends a null message (rare)
            log.warn("⚠️ Received null PaymentResult at partition={} offset={}",
                    record.partition(), record.offset());
        }
    }
}
