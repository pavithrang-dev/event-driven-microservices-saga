package com.pavithranApp.ProductsMicroservice.Service;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.OrderCreatedEvent;
import com.pavithran.core.events.PaymentFailedEvent;
import com.pavithran.core.events.ProductReservationCancelledEvent;
import com.pavithran.core.events.ProductReservationFailedEvent;
import com.pavithran.core.events.ProductReservedEvent;
import com.pavithranApp.ProductsMicroservice.Entity.Product;
import com.pavithranApp.ProductsMicroservice.Entity.ProductReservation;
import com.pavithranApp.ProductsMicroservice.Repository.ProductRepository;
import com.pavithranApp.ProductsMicroservice.Repository.ProductReservationRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class InventoryService {

    private final Logger LOGGER = LoggerFactory.getLogger(getClass());

    private final ProductRepository productRepository;
    private final ProductReservationRepository reservationRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public InventoryService(ProductRepository productRepository,
                            ProductReservationRepository reservationRepository,
                            KafkaTemplate<String, Object> kafkaTemplate) {
        this.productRepository = productRepository;
        this.reservationRepository = reservationRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    // Saga step 2 (local transaction): reserve stock for the order.
    @Transactional
    public void reserve(OrderCreatedEvent event) {
        if (reservationRepository.existsById(event.orderId())) {
            LOGGER.info("Order {} already reserved, skipping duplicate event", event.orderId());
            return;
        }

        Product product = productRepository.findById(event.productId()).orElse(null);
        if (product == null || product.getQuantity() < event.quantity()) {
            String reason = product == null ? "Product not found" : "Insufficient stock";
            LOGGER.warn("Reservation FAILED for order {}: {}", event.orderId(), reason);
            kafkaTemplate.send(KafkaTopics.PRODUCT_RESERVATION_FAILED, event.orderId(),
                    new ProductReservationFailedEvent(event.orderId(), event.productId(), reason));
            return;
        }

        product.setQuantity(product.getQuantity() - event.quantity());
        reservationRepository.save(new ProductReservation(event.orderId(), event.productId(), event.quantity()));
        LOGGER.info("Reserved {} of product {} for order {}. Stock left: {}",
                event.quantity(), event.productId(), event.orderId(), product.getQuantity());

        kafkaTemplate.send(KafkaTopics.PRODUCT_RESERVED, event.orderId(),
                new ProductReservedEvent(event.orderId(), event.productId(), event.quantity(),
                        event.amount(), event.customerEmail()));
    }

    // COMPENSATING transaction: payment failed, so give the stock back.
    @Transactional
    public void release(PaymentFailedEvent event) {
        ProductReservation reservation = reservationRepository.findById(event.orderId()).orElse(null);
        if (reservation == null || reservation.getStatus() == ProductReservation.Status.RELEASED) {
            LOGGER.info("Nothing to release for order {}", event.orderId());
            return;
        }

        Product product = productRepository.findById(reservation.getProductId()).orElseThrow();
        product.setQuantity(product.getQuantity() + reservation.getQuantity());
        reservation.release();
        LOGGER.info("COMPENSATION: released {} of product {} for order {}. Stock now: {}",
                reservation.getQuantity(), product.getId(), event.orderId(), product.getQuantity());

        kafkaTemplate.send(KafkaTopics.PRODUCT_RESERVATION_CANCELLED, event.orderId(),
                new ProductReservationCancelledEvent(event.orderId(), reservation.getProductId(), event.reason()));
    }
}
