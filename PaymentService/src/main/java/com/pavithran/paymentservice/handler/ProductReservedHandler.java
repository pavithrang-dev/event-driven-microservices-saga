package com.pavithran.paymentservice.handler;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.ProductReservedEvent;
import com.pavithran.paymentservice.service.PaymentService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class ProductReservedHandler {

    private final PaymentService paymentService;

    public ProductReservedHandler(PaymentService paymentService) {
        this.paymentService = paymentService;
    }

    @KafkaListener(topics = KafkaTopics.PRODUCT_RESERVED)
    public void onProductReserved(ProductReservedEvent event) {
        paymentService.process(event);
    }
}
