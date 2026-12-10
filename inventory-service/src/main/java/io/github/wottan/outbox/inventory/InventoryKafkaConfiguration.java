package io.github.wottan.outbox.inventory;

import org.springframework.boot.kafka.autoconfigure.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.CommonContainerStoppingErrorHandler;
import org.springframework.kafka.listener.ContainerProperties;

@Configuration(proxyBeanMethods = false)
class InventoryKafkaConfiguration {

    @Bean
    ConcurrentKafkaListenerContainerFactory<Object, Object> inventoryKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer, ConsumerFactory<Object, Object> consumerFactory) {
        var factory = new ConcurrentKafkaListenerContainerFactory<Object, Object>();
        configurer.configure(factory, consumerFactory);
        var stop = new CommonContainerStoppingErrorHandler() {
            @Override
            public boolean isAckAfterHandle() {
                return false;
            }
        };
        factory.setCommonErrorHandler(stop);
        factory.setConcurrency(1);
        var config = factory.getContainerProperties();
        config.setAckMode(ContainerProperties.AckMode.MANUAL);
        config.setAsyncAcks(false);
        config.setAssignmentCommitOption(ContainerProperties.AssignmentCommitOption.NEVER);
        config.setStopImmediate(true);
        return factory;
    }
}
