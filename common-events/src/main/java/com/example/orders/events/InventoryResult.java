package com.example.orders.events;

public record InventoryResult(String eventId, String orderId, boolean reserved, String reason) {}
