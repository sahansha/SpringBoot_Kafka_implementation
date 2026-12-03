package org.sahansha.orderplatform.notification;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.sahansha.orderplatform.common.OrderCreated;
import org.sahansha.orderplatform.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Reads the SAME topic as inventory-service but in a DIFFERENT group (notification-group).
 * Each group gets its own full copy of every message and tracks its own offsets.
 */
@Component
public class NotificationListener {

    private static final Logger log = LoggerFactory.getLogger(NotificationListener.class);

    private final String instanceId;

    public NotificationListener(@Value("${instance.id}") String instanceId) {
        this.instanceId = instanceId;
    }

    @KafkaListener(topics = Topics.ORDERS_CREATED)
    public void onOrder(ConsumerRecord<String, OrderCreated> record) {
        OrderCreated order = record.value();
        log.info("[{}] EMAIL to {} : order {} confirmed (partition={} offset={})",
                instanceId, order.customerId(), order.orderId(), record.partition(), record.offset());
    }
}
