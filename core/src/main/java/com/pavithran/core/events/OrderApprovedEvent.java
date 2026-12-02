package com.pavithran.core.events;

public record OrderApprovedEvent(String orderId, String customerEmail) {
}
