package com.pavithran.orderservice.handler;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.PaymentProcessedEvent;
import com.pavithran.core.events.ProductReservationCancelledEvent;
import com.pavithran.core.events.ProductReservationFailedEvent;
import com.pavithran.orderservice.service.OrderService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class OrderSagaHandler {

    private final OrderService orderService;

    public OrderSagaHandler(OrderService orderService) {
        this.orderService = orderService;
    }

    @KafkaListener(topics = KafkaTopics.PAYMENT_PROCESSED)
    public void onPaymentProcessed(PaymentProcessedEvent event) {
        orderService.approve(event.orderId());
    }

    @KafkaListener(topics = KafkaTopics.PRODUCT_RESERVATION_FAILED)
    public void onReservationFailed(ProductReservationFailedEvent event) {
        orderService.reject(event.orderId(), event.reason());
    }

    @KafkaListener(topics = KafkaTopics.PRODUCT_RESERVATION_CANCELLED)
    public void onReservationCancelled(ProductReservationCancelledEvent event) {
        orderService.reject(event.orderId(), event.reason());
    }
}
