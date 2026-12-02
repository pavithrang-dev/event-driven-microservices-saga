package com.pavithran.paymentservice.entity;

import jakarta.persistence.Column;
import jakarta.persistence.Entity;
import jakarta.persistence.EnumType;
import jakarta.persistence.Enumerated;
import jakarta.persistence.Id;

import java.math.BigDecimal;

@Entity
public class Payment {

    public enum Status { SUCCESS, FAILED }

    @Id
    private String id;

    // unique = DB-level guard: one payment per order even if the event is delivered twice
    @Column(unique = true)
    private String orderId;
    private BigDecimal amount;

    @Enumerated(EnumType.STRING)
    private Status status;

    protected Payment() {
    }

    public Payment(String id, String orderId, BigDecimal amount, Status status) {
        this.id = id;
        this.orderId = orderId;
        this.amount = amount;
        this.status = status;
    }

    public String getId() {
        return id;
    }

    public String getOrderId() {
        return orderId;
    }

    public BigDecimal getAmount() {
        return amount;
    }

    public Status getStatus() {
        return status;
    }
}
