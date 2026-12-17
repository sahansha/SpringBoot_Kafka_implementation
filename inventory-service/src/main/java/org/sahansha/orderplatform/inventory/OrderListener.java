package org.sahansha.orderplatform.inventory;

import org.sahansha.orderplatform.common.OrderCreated;
import org.sahansha.orderplatform.common.Topics;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.sahansha.orderplatform.inventory.service.InventoryService;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.Map;

@Component
public class OrderListener implements ConsumerSeekAware {

    private static final Logger log = LoggerFactory.getLogger(OrderListener.class);

    private final String instanceId;
    private final long processingDelayMs;
    private final boolean crashSimulationEnabled;
    private final InventoryService inventoryService;

    public OrderListener(@Value("${instance.id}") String instanceId,
                         @Value("${inventory.processing-delay-ms:0}") long processingDelayMs,
                         @Value("${inventory.crash-simulation-enabled:false}") boolean crashSimulationEnabled,
                         InventoryService inventoryService) {
        this.instanceId = instanceId;
        this.processingDelayMs = processingDelayMs;
        this.crashSimulationEnabled = crashSimulationEnabled;
        this.inventoryService = inventoryService;
        log.info("[{}] started (crash simulation = {})", instanceId, crashSimulationEnabled);
    }

    /**
     * Manual acknowledgment (listener.ack-mode: manual):
     * the offset is committed ONLY when ack.acknowledge() is called.
     * If the method throws, the DefaultErrorHandler (see KafkaErrorConfig) retries with backoff,
     * then publishes the record to the dead-letter topic and moves on.
     */
    @KafkaListener(topics = Topics.ORDERS_CREATED)
    public void onOrder(ConsumerRecord<String, OrderCreated> record, Acknowledgment ack) throws Exception {
        OrderCreated order = record.value();
        log.info("[{}] thread={} partition={} offset={} key={} orderId={} product={}",
                instanceId, Thread.currentThread().getName(),
                record.partition(), record.offset(), record.key(), order.orderId(), order.productId());

        if (processingDelayMs > 0) {
            Thread.sleep(processingDelayMs);
        }

        inventoryService.reserve(order); // may throw -> retry / DLT

        maybeCrash(order);

        ack.acknowledge(); // commit offset: "this record is fully processed"
    }

    /** Simulates a crash AFTER the work is done but BEFORE the offset commit => at-least-once redelivery. */
    private void maybeCrash(OrderCreated order) throws Exception {
        if (!crashSimulationEnabled || !"CRASH".equals(order.productId())) {
            return;
        }
        Path marker = Path.of(System.getProperty("java.io.tmpdir"), "kafka-demo-crash-" + order.orderId());
        if (!Files.exists(marker)) { // crash only once per order, otherwise it would crash forever
            Files.createFile(marker);
            log.error("[{}] SIMULATED CRASH after processing order {} but before ack!", instanceId, order.orderId());
            Runtime.getRuntime().halt(1);
        }
    }

    @Override
    public void onPartitionsAssigned(Map<TopicPartition, Long> assignments, ConsumerSeekCallback callback) {
        log.warn("[{}] thread={} ASSIGNED partitions: {}",
                instanceId, Thread.currentThread().getName(), assignments.keySet());
    }

    @Override
    public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
        log.warn("[{}] thread={} REVOKED partitions: {}",
                instanceId, Thread.currentThread().getName(), partitions);
    }
}
