package com.pavithran.core.events;

public record PaymentFailedEvent(String orderId, String productId, String reason) {
}
