package com.example.orders.events;

import java.util.List;

public record OrderCreated(String eventId, String orderId, String customerId, List<OrderItem> items) {}
