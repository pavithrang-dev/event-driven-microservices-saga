package com.pavithran.core.events;

import java.math.BigDecimal;

public record OrderCreatedEvent(String orderId, String productId, Integer quantity,
                                BigDecimal amount, String customerEmail) {
}
