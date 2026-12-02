package com.pavithran.orderservice.entity;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;
import jakarta.persistence.Table;

import java.math.BigDecimal;

// "order" is a reserved SQL keyword, hence the explicit table name.
@Entity
@Table(name = "orders")
public class Order {

    @Id
    private String id;
    private String productId;
    private Integer quantity;
    private BigDecimal amount;
    private String customerEmail;

    @Enumerated(EnumType.STRING)
    private OrderStatus status;
    private String reason;

    protected Order() {
    }

    public Order(String id, String productId, Integer quantity, BigDecimal amount, String customerEmail) {
        this.id = id;
        this.productId = productId;
        this.quantity = quantity;
        this.amount = amount;
        this.customerEmail = customerEmail;
        this.status = OrderStatus.PENDING;
    }

    public void approve() {
        this.status = OrderStatus.APPROVED;
    }

    public void reject(String reason) {
        this.status = OrderStatus.REJECTED;
        this.reason = reason;
    }

    public String getId() {
        return id;
    }

    public String getProductId() {
        return productId;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public String getCustomerEmail() {
        return customerEmail;
    }

    public OrderStatus getStatus() {
        return status;
    }

    public String getReason() {
        return reason;
    }
}
