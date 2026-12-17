package org.sahansha.orderplatform.notification;

import org.sahansha.orderplatform.common.OrderCreated;
import org.sahansha.orderplatform.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.DltHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.annotation.RetryableTopic;
import org.springframework.kafka.retrytopic.DltStrategy;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.retry.annotation.Backoff;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Week 3, NON-BLOCKING retries with @RetryableTopic.
 *
 * Compare with inventory-service, which retries in place (blocking: the partition is stuck while it retries).
 * Here a failed record is published to a retry topic and the main topic keeps flowing:
 *
 *   orders.created -> orders.created-retry-0 (after 2s) -> orders.created-retry-1 (after 4s)
 *                  -> orders.created-retry-2 (after 8s) -> orders.created-dlt
 */
@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    private final String instanceId;
    private final Map<String, AtomicInteger> attemptsByOrder = new ConcurrentHashMap<>();

    public NotificationListener(@Value("${instance.id}") String instanceId) {
        this.instanceId = instanceId;
    }

    @RetryableTopic(
            attempts = "4",                                   // 1 original + 3 retries
            backoff = @Backoff(delay = 2000, multiplier = 2.0),
            numPartitions = "6",                              // same as the source topic
            replicationFactor = "1",
            kafkaTemplate = "retryKafkaTemplate",             // bean defined in KafkaRetryConfig
            dltStrategy = DltStrategy.FAIL_ON_ERROR)          // if the DLT handler fails, don't loop
    @KafkaListener(topics = Topics.ORDERS_CREATED)
    public void onOrder(OrderCreated order,
                        @Header(KafkaHeaders.RECEIVED_TOPIC) String topic,
                        @Header(KafkaHeaders.RECEIVED_PARTITION) int partition) {
        log.info("[{}] received from topic={} partition={} orderId={} product={}",
                instanceId, topic, partition, order.orderId(), order.productId());

        switch (order.productId()) {
            case "FAIL" -> throw new IllegalStateException("Email provider down (simulated) for " + order.orderId());
            case "FLAKY" -> {
                int attempt = attemptsByOrder.computeIfAbsent(order.orderId(), k -> new AtomicInteger()).incrementAndGet();
                if (attempt <= 2) {
                    throw new IllegalStateException("Flaky email provider, attempt " + attempt);
                }
            }
            default -> {
            }
        }

        log.info("[{}] EMAIL to {} : order {} confirmed", instanceId, order.customerId(), order.orderId());
    }

    /** Called for records that exhausted all retries (or hit a non-retryable error). */
    @DltHandler
    public void onDeadLetter(Object payload, @Header(KafkaHeaders.RECEIVED_TOPIC) String topic) {
        log.error("[{}] DEAD LETTER from {} : {}", instanceId, topic, payload);
    }
}
