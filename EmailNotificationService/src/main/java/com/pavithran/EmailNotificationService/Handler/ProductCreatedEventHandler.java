package com.pavithran.EmailNotificationService.Handler;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.ProductCreatedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaHandler;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
@KafkaListener(topics = KafkaTopics.PRODUCT_CREATED)
public class ProductCreatedEventHandler {
    private final Logger LOGGER = LoggerFactory.getLogger(getClass());
    @KafkaHandler
    public void handle(ProductCreatedEvent productCreatedEvent){
             LOGGER.info("Received a new Event: "+productCreatedEvent.getTitle()    );
    }

}
