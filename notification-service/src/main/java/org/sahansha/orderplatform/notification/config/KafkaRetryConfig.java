package org.sahansha.orderplatform.notification.config;


import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Serializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.sahansha.orderplatform.common.OrderCreated;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.serializer.DelegatingByTypeSerializer;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.LinkedHashMap;
import java.util.Map;

@Configuration
public class KafkaRetryConfig {

    /**
     * The retry-topic framework publishes failed records using this template.
     * byte[] covers records that could not be deserialized; OrderCreated covers business failures.
     */
    @Bean
    public KafkaTemplate<String, Object> retryKafkaTemplate(KafkaProperties kafkaProperties) {
        Map<String, Object> cfg = kafkaProperties.buildProducerProperties(null);

        Map<Class<?>, Serializer<?>> delegates = new LinkedHashMap<>();
        delegates.put(byte[].class, new ByteArraySerializer());
        delegates.put(OrderCreated.class, new JsonSerializer<OrderCreated>());

        return new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(
                cfg, new StringSerializer(), new DelegatingByTypeSerializer(delegates)));
    }
}
