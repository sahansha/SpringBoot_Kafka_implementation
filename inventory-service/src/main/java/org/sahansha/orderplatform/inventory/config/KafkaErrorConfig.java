package org.sahansha.orderplatform.inventory.config;

import org.sahansha.orderplatform.common.OrderCreated;
import org.sahansha.orderplatform.common.Topics;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class KafkaErrorConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorConfig.class);

    // Also declared by order-service; declaring it here too is harmless and makes this service standalone.
    @Bean
    public NewTopic ordersCreatedDlt() {
        return TopicBuilder.name(Topics.ORDERS_CREATED_DLT).partitions(3).replicas(1).build();
    }

    /**
     * Template used ONLY to publish failed records to the dead-letter topic.
     * It must handle two value types:
     *  - byte[]       : records that could not be deserialized (raw bytes are preserved)
     *  - OrderCreated : records that failed in business logic
     */
    @Bean
    public KafkaTemplate<String, Object> dltKafkaTemplate(KafkaProperties kafkaProperties) {
        Map<String, Object> cfg = kafkaProperties.buildProducerProperties(null);
        cfg.put(ProducerConfig.ACKS_CONFIG, "all");

        Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(OrderCreated.class, new JsonSerializer<OrderCreated>());

        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                cfg, new StringSerializer(), new DelegatingByTypeSerializer(delegates)));
    }

    /**
     * Spring Boot picks up a CommonErrorHandler bean and applies it to @KafkaListener containers.
     *
     * Behavior:
     *  - exception in listener -> retry in place (blocking!) with exponential backoff: 1s, 2s, 4s
     *  - still failing         -> publish to "<topic>.DLT" with exception info in headers, then continue
     *  - non-retryable errors (deserialization, IllegalArgumentException) -> straight to the DLT
     */
    @Bean
    public DefaultErrorHandler errorHandler(KafkaTemplate<String, Object> dltKafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                dltKafkaTemplate,
                // partition -1 = let the producer choose (DLT has fewer partitions than the source topic)
                (record, ex) -> {
                    log.error("Sending record to DLT: topic={} partition={} offset={} cause={}",
                            record.topic(), record.partition(), record.offset(), rootMessage(ex));
                    return new TopicPartition(record.topic() + ".DLT", -1);
                });

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(3);
        backOff.setInitialInterval(1_000L);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(10_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(IllegalArgumentException.class);
        // With manual ack, tell the container to commit the offset of a record that was sent to the DLT.
        handler.setCommitRecovered(true);
        handler.setRetryListeners((record, ex, attempt) ->
                log.warn("Retry attempt {} failed for offset {}: {}", attempt, record.offset(), rootMessage(ex)));
        return handler;
    }

    private static String rootMessage(Throwable t) {
        while (t.getCause() != null && t.getCause() != t) {
            t = t.getCause();
        }
        return t.getClass().getSimpleName() + ": " + t.getMessage();
    }
}
