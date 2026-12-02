package com.pavithranApp.ProductsMicroservice.Handler;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.OrderCreatedEvent;
import com.pavithran.core.events.PaymentFailedEvent;
import com.pavithranApp.ProductsMicroservice.Service.InventoryService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderEventsHandler {

    private final InventoryService inventoryService;

    public OrderEventsHandler(InventoryService inventoryService) {
        this.inventoryService = inventoryService;
    }

    @KafkaListener(topics = KafkaTopics.ORDER_CREATED)
    public void onOrderCreated(OrderCreatedEvent event) {
        inventoryService.reserve(event);
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_FAILED)
    public void onPaymentFailed(PaymentFailedEvent event) {
        inventoryService.release(event);
    }
}
