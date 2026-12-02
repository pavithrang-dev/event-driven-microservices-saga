package com.pavithran.core.events;

public record OrderRejectedEvent(String orderId, String customerEmail, String reason) {
}
