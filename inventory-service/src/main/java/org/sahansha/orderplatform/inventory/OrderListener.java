package org.sahansha.orderplatform.inventory;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.sahansha.orderplatform.common.OrderCreated;
import org.sahansha.orderplatform.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.listener.ConsumerSeekAware;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Map;

@Component
public class OrderListener implements ConsumerSeekAware {

    public static final Logger log= LoggerFactory.getLogger(OrderListener.class);

    private final String instanceId;
    private final long processingDelayMs;

    public OrderListener(@Value("${instance.id}") String instanceId,
                         @Value("${inventory.processing-delay-ms:0}") long processingDelayMs) {
        this.instanceId = instanceId;
        this.processingDelayMs = processingDelayMs;
        log.info("[{}] started, processing delay = {} ms", instanceId, processingDelayMs);
    }

    // Group id and concurrency come from application.yml.
    // concurrency=N creates N consumer threads inside this ONE instance, all in the same group.
    @KafkaListener(topics = Topics.ORDERS_CREATED)
    public void onOrder(ConsumerRecord<String, OrderCreated> record) throws InterruptedException {
        OrderCreated order = record.value();
        log.info("[{}] thread={} partition={} offset={} key={} orderId={}",
                instanceId, Thread.currentThread().getName(),
                record.partition(), record.offset(), record.key(), order.orderId());
        if (processingDelayMs > 0) {
            Thread.sleep(processingDelayMs); // simulate slow work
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
