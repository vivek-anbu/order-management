package com.example.orders.inventory;

import com.example.orders.events.InventoryResult;
import com.example.orders.events.OrderCreated;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@Component
public class InventoryListener {
    private final ObjectMapper mapper;
    private final KafkaTemplate<String, String> kafka;
    private final ConcurrentHashMap<String, Integer> stock = new ConcurrentHashMap<>();

    public InventoryListener(ObjectMapper mapper, KafkaTemplate<String, String> kafka) {
        this.mapper = mapper;
        this.kafka = kafka;
        stock.put("book-7", 10);
        stock.put("keyboard-2", 5);
        stock.put("coffee-3", 0);
    }

    @KafkaListener(topics = "orders.created", groupId = "inventory-service")
    public void handle(String json) throws JsonProcessingException {
        OrderCreated order = mapper.readValue(json, OrderCreated.class);
        boolean available = order.items().stream().allMatch(item -> stock.getOrDefault(item.productId(), 0) >= item.quantity());
        String reason = available ? "Inventory reserved" : "Insufficient stock or unknown product";
        if (available)
            order.items().forEach(item -> stock.compute(item.productId(), (key, count) -> count - item.quantity()));
        InventoryResult result = new InventoryResult(UUID.randomUUID().toString(), order.orderId(), available, reason);
        String topic = available ? "inventory.reserved" : "inventory.rejected";
        kafka.send(topic, order.orderId(), mapper.writeValueAsString(result));
        System.out.printf("Inventory result for %s: %s%n", order.orderId(), reason);
    }
}
