package org.sahansha.orderplatform.order.service;

import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.CompletableFuture;

/**
 * Sends raw String payloads (bypassing the JSON serializer) so we can publish
 * malformed messages, i.e. poison pills. Intentionally NOT a @Bean KafkaTemplate,
 * so it doesn't replace the auto-configured JSON template.
 */
@Component
public class RawProducer {

    private final KafkaTemplate<String, String> template;

    public RawProducer(KafkaProperties kafkaProperties) {
        Map<String, Object> cfg = kafkaProperties.buildProducerProperties(null);
        cfg.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        cfg.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        this.template = new KafkaTemplate<>(new DefaultKafkaProducerFactory<>(cfg));
    }

    public CompletableFuture<SendResult<String, String>> send(String topic, String key, String rawValue) {
        return template.send(topic, key, rawValue);
    }
}
