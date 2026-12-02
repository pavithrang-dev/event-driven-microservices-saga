package com.pavithran.paymentservice.service;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.PaymentFailedEvent;
import com.pavithran.core.events.PaymentProcessedEvent;
import com.pavithran.core.events.ProductReservedEvent;
import com.pavithran.paymentservice.entity.Payment;
import com.pavithran.paymentservice.repository.PaymentRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.math.BigDecimal;
import java.util.UUID;

@Service
public class PaymentService {

    private final Logger LOGGER = LoggerFactory.getLogger(getClass());

    private final PaymentRepository paymentRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final BigDecimal maxAmount;

    public PaymentService(PaymentRepository paymentRepository,
                          KafkaTemplate<String, Object> kafkaTemplate,
                          @Value("${payment.max-amount}") BigDecimal maxAmount) {
        this.paymentRepository = paymentRepository;
        this.kafkaTemplate = kafkaTemplate;
        this.maxAmount = maxAmount;
    }

    // Saga step 3 (local transaction): charge the customer.
    @Transactional
    public void process(ProductReservedEvent event) {
        if (paymentRepository.existsByOrderId(event.orderId())) {
            LOGGER.info("Payment for order {} already processed, skipping duplicate", event.orderId());
            return;
        }

        String paymentId = UUID.randomUUID().toString();

        // Fake payment gateway: decline big amounts so we can demo compensation.
        if (event.amount().compareTo(maxAmount) > 0) {
            paymentRepository.save(new Payment(paymentId, event.orderId(), event.amount(), Payment.Status.FAILED));
            String reason = "Payment declined: amount " + event.amount() + " exceeds limit " + maxAmount;
            LOGGER.warn("Payment FAILED for order {}: {}", event.orderId(), reason);
            kafkaTemplate.send(KafkaTopics.PAYMENT_FAILED, event.orderId(),
                    new PaymentFailedEvent(event.orderId(), event.productId(), reason));
            return;
        }

        paymentRepository.save(new Payment(paymentId, event.orderId(), event.amount(), Payment.Status.SUCCESS));
        LOGGER.info("Payment SUCCESS for order {} (paymentId {})", event.orderId(), paymentId);
        kafkaTemplate.send(KafkaTopics.PAYMENT_PROCESSED, event.orderId(),
                new PaymentProcessedEvent(event.orderId(), paymentId));
    }
}
