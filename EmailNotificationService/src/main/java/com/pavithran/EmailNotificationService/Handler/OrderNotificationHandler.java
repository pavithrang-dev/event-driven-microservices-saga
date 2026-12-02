package com.pavithran.EmailNotificationService.Handler;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.OrderApprovedEvent;
import com.pavithran.core.events.OrderRejectedEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

// Last step of the saga: just notify. A real app would use JavaMailSender here.
@Component
public class OrderNotificationHandler {

    private final Logger LOGGER = LoggerFactory.getLogger(getClass());

    @KafkaListener(topics = KafkaTopics.ORDER_APPROVED)
    public void onOrderApproved(OrderApprovedEvent event) {
        LOGGER.info("EMAIL to {}: Your order {} is CONFIRMED", event.customerEmail(), event.orderId());
    }

    @KafkaListener(topics = KafkaTopics.ORDER_REJECTED)
    public void onOrderRejected(OrderRejectedEvent event) {
        LOGGER.info("EMAIL to {}: Sorry, your order {} FAILED. Reason: {}",
                event.customerEmail(), event.orderId(), event.reason());
    }
}
