package com.pavithran.core.events;

public record ProductReservationCancelledEvent(String orderId, String productId, String reason) {
}
