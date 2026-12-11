package io.github.wottan.outbox.order;

import java.time.Duration;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration(proxyBeanMethods = false)
@EnableScheduling
@ConditionalOnProperty(name = "orders.outbox.enabled", havingValue = "true", matchIfMissing = true)
class OutboxConfiguration {

    @Bean
    OutboxRelay outboxRelay(OutboxStore store, KafkaTemplate<Object, Object> kafka,
                           @Value("${orders.outbox.retry-jitter:0.2}") double jitter) {
        return new OutboxRelay(store, sender(kafka), Duration.ofSeconds(45), Duration.ofSeconds(17), jitter);
    }

    static OutboxRelay.Sender sender(KafkaTemplate<Object, Object> kafka) {
        return record -> kafka.send(new ProducerRecord<Object, Object>(
                record.topic(), record.partition(), record.timestamp(), record.key(), record.value()))
                .thenApply(SendResult::getRecordMetadata);
    }
}
