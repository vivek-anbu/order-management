package com.example.orders.events;

public record OrderStatusEvent(String eventId, String orderId, String status, String reason) {}
