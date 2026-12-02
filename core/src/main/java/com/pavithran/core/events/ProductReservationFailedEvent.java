package com.pavithran.core.events;

public record ProductReservationFailedEvent(String orderId, String productId, String reason) {
}
