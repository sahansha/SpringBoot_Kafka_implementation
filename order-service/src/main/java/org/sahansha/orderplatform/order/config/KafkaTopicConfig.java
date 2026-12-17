package org.sahansha.orderplatform.order.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.sahansha.orderplatform.common.Topics;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {

    @Bean
    public NewTopic ordersCreated()
    {
        return TopicBuilder
                .name(Topics.ORDERS_CREATED)
                .partitions(6)
                .replicas(1)
                .build();
    }

    // Dead-letter topic for inventory-service (must exist: broker auto-create is off).
    @Bean
    public NewTopic ordersCreatedDlt() {
        return TopicBuilder.name(Topics.ORDERS_CREATED_DLT)
                .partitions(3)
                .replicas(1)
                .build();
    }
}
