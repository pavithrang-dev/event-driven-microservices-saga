package com.pavithran.orderservice.config;

import com.pavithran.core.events.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaConfig {

    @Bean
    NewTopic orderCreatedTopic() {
        return TopicBuilder.name(KafkaTopics.ORDER_CREATED).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic orderApprovedTopic() {
        return TopicBuilder.name(KafkaTopics.ORDER_APPROVED).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic orderRejectedTopic() {
        return TopicBuilder.name(KafkaTopics.ORDER_REJECTED).partitions(3).replicas(1).build();
    }
}
