package com.pavithranApp.ProductsMicroservice.Entity;

import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;

// Remembers WHAT was reserved for an order, so compensation knows exactly what to give back.
@Entity
public class ProductReservation {

    public enum Status { RESERVED, RELEASED }

    @Id
    private String orderId;
    private String productId;
    private Integer quantity;

    @Enumerated(EnumType.STRING)
    private Status status;

    protected ProductReservation() {
    }

    public ProductReservation(String orderId, String productId, Integer quantity) {
        this.orderId = orderId;
        this.productId = productId;
        this.quantity = quantity;
        this.status = Status.RESERVED;
    }

    public String getOrderId() {
        return orderId;
    }

    public String getProductId() {
        return productId;
    }

    public Integer getQuantity() {
        return quantity;
    }

    public Status getStatus() {
        return status;
    }

    public void release() {
        this.status = Status.RELEASED;
    }
}
