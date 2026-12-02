package com.pavithranApp.ProductsMicroservice;

import com.pavithran.core.events.KafkaTopics;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

// Each service creates the topics it PRODUCES to. replicas=1 because local Kafka has 1 broker.
@Configuration
public class KafkaConfig {

    @Bean
    NewTopic productCreatedTopic() {
        return TopicBuilder.name(KafkaTopics.PRODUCT_CREATED).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic productReservedTopic() {
        return TopicBuilder.name(KafkaTopics.PRODUCT_RESERVED).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic productReservationFailedTopic() {
        return TopicBuilder.name(KafkaTopics.PRODUCT_RESERVATION_FAILED).partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic productReservationCancelledTopic() {
        return TopicBuilder.name(KafkaTopics.PRODUCT_RESERVATION_CANCELLED).partitions(3).replicas(1).build();
    }
}
