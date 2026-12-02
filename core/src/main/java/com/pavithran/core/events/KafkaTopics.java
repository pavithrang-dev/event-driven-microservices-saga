package com.pavithran.core.events;

// Single source of truth for topic names, so producers and consumers can't drift apart.
public final class KafkaTopics {

    private KafkaTopics() {
    }

    public static final String PRODUCT_CREATED = "product-created-events-topic";

    public static final String ORDER_CREATED = "order-created-events";
    public static final String ORDER_APPROVED = "order-approved-events";
    public static final String ORDER_REJECTED = "order-rejected-events";

    public static final String PRODUCT_RESERVED = "product-reserved-events";
    public static final String PRODUCT_RESERVATION_FAILED = "product-reservation-failed-events";
    public static final String PRODUCT_RESERVATION_CANCELLED = "product-reservation-cancelled-events";

    public static final String PAYMENT_PROCESSED = "payment-processed-events";
    public static final String PAYMENT_FAILED = "payment-failed-events";
}
