package com.pavithran.core.events;

public record PaymentProcessedEvent(String orderId, String paymentId) {
}
