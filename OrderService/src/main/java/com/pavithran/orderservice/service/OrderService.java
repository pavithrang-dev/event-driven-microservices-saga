package com.pavithran.orderservice.service;

import com.pavithran.core.events.KafkaTopics;
import com.pavithran.core.events.OrderApprovedEvent;
import com.pavithran.core.events.OrderCreatedEvent;
import com.pavithran.core.events.OrderRejectedEvent;
import com.pavithran.orderservice.dto.CreateOrderRequest;
import com.pavithran.orderservice.entity.Order;
import com.pavithran.orderservice.entity.OrderStatus;
import com.pavithran.orderservice.repository.OrderRepository;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Optional;
import java.util.UUID;

@Service
public class OrderService {

    private final Logger LOGGER = LoggerFactory.getLogger(getClass());

    private final OrderRepository orderRepository;
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public OrderService(OrderRepository orderRepository, KafkaTemplate<String, Object> kafkaTemplate) {
        this.orderRepository = orderRepository;
        this.kafkaTemplate = kafkaTemplate;
    }

    // Saga step 1: local transaction + event that starts the saga.
    @Transactional
    public Order createOrder(CreateOrderRequest request) {
        String orderId = UUID.randomUUID().toString();
        Order order = orderRepository.save(new Order(orderId, request.productId(), request.quantity(),
                request.amount(), request.customerEmail()));
        LOGGER.info("Order {} created with status PENDING", orderId);

        // orderId as key -> every event of this order lands on the same partition (ordering).
        kafkaTemplate.send(KafkaTopics.ORDER_CREATED, orderId,
                new OrderCreatedEvent(orderId, request.productId(), request.quantity(),
                        request.amount(), request.customerEmail()));
        return order;
    }

    // Saga end (success).
    @Transactional
    public void approve(String orderId) {
        Order order = orderRepository.findById(orderId).orElseThrow();
        if (order.getStatus() != OrderStatus.PENDING) {
            LOGGER.info("Order {} already {}, ignoring duplicate", orderId, order.getStatus());
            return;
        }
        order.approve();
        LOGGER.info("Order {} APPROVED", orderId);
        kafkaTemplate.send(KafkaTopics.ORDER_APPROVED, orderId,
                new OrderApprovedEvent(orderId, order.getCustomerEmail()));
    }

    // Saga end (failure) = compensation of step 1.
    @Transactional
    public void reject(String orderId, String reason) {
        Order order = orderRepository.findById(orderId).orElseThrow();
        if (order.getStatus() != OrderStatus.PENDING) {
            LOGGER.info("Order {} already {}, ignoring duplicate", orderId, order.getStatus());
            return;
        }
        order.reject(reason);
        LOGGER.warn("Order {} REJECTED: {}", orderId, reason);
        kafkaTemplate.send(KafkaTopics.ORDER_REJECTED, orderId,
                new OrderRejectedEvent(orderId, order.getCustomerEmail(), reason));
    }

    public Optional<Order> findById(String orderId) {
        return orderRepository.findById(orderId);
    }
}
