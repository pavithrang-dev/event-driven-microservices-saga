package com.pavithran.orderservice.dto;

import java.math.BigDecimal;

public record CreateOrderRequest(String productId, Integer quantity, BigDecimal amount, String customerEmail) {
}
