package org.sahansha.orderplatform.order.service;

import org.apache.kafka.common.protocol.types.Field;
import org.sahansha.orderplatform.common.OrderCreated;
import org.sahansha.orderplatform.common.Topics;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import javax.swing.plaf.PanelUI;
import java.util.concurrent.CompletableFuture;

@Service
public class OrderProducer {

    private static final Logger log= LoggerFactory.getLogger(OrderProducer.class);
    private final KafkaTemplate<String, OrderCreated> kafkaTemplate;

    public OrderProducer(KafkaTemplate<String, OrderCreated> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    /**
     * Sends an order. The key decides the partition:
     * same key-> same partition (ordering preserved) ; null key -> spread across partitions.
     */

    public CompletableFuture<SendResult<String,OrderCreated>> send(String key,OrderCreated order)
    {
        return kafkaTemplate.send(Topics.ORDERS_CREATED,key,order)
                .whenComplete((result,ex)->{
                   if(ex!=null)
                   {
                       log.error("Failed to send order {}",order.orderId(),ex);
                   }
                   else{
                       var meta=result.getRecordMetadata();
                       log.info("Sent Order {} key={} -> partition={} offset={}"
                               ,order.orderId(),key,meta.partition(),meta.offset());
                   }
                });
    }
}
