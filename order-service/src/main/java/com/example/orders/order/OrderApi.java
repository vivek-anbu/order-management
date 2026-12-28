package com.example.orders.order;

import com.example.orders.events.OrderCreated;
import com.example.orders.events.OrderItem;
import com.example.orders.events.OrderStatusEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.server.ResponseStatusException;

import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

@RestController
@RequestMapping("/orders")
public class OrderApi {
    private final KafkaTemplate<String, String> kafka;
    private final ObjectMapper mapper;
    private final ConcurrentHashMap<String, OrderStatusEvent> orders = new ConcurrentHashMap<>();

    public OrderApi(KafkaTemplate<String, String> kafka, ObjectMapper mapper) {
        this.kafka = kafka;
        this.mapper = mapper;
    }

    public record CreateOrderRequest(String customerId, List<OrderItem> items) {
    }

    @PostMapping
    @ResponseStatus(HttpStatus.ACCEPTED)
    public OrderStatusEvent create(@RequestBody CreateOrderRequest request) {
        if (request.customerId() == null || request.customerId().isBlank() || request.items() == null || request.items().isEmpty()) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "customerId and at least one item are required");
        }
        if (request.items().stream().anyMatch(i -> i.productId() == null || i.productId().isBlank() || i.quantity() < 1)) {
            throw new ResponseStatusException(HttpStatus.BAD_REQUEST, "Each item needs a productId and quantity greater than zero");
        }
        String id = "ord-" + UUID.randomUUID();
        OrderStatusEvent initial = new OrderStatusEvent(UUID.randomUUID().toString(), id, "PENDING", null);
        orders.put(id, initial);
        publish("orders.created", id, new OrderCreated(UUID.randomUUID().toString(), id, request.customerId(), request.items()));
        return initial;
    }

    @GetMapping("/{orderId}")
    public OrderStatusEvent get(@PathVariable("orderId") String orderId) {
        OrderStatusEvent order = orders.get(orderId);
        if (order == null)
            throw new ResponseStatusException(HttpStatus.NOT_FOUND, "Order not found in this service instance");
        return order;
    }

    @KafkaListener(topics = {"inventory.reserved", "inventory.rejected"}, groupId = "order-service")
    public void onInventoryResult(String json) throws JsonProcessingException {
        var result = mapper.readValue(json, com.example.orders.events.InventoryResult.class);
        String status = result.reserved() ? "CONFIRMED" : "REJECTED";
        var event = new OrderStatusEvent(UUID.randomUUID().toString(), result.orderId(), status, result.reason());
        orders.put(result.orderId(), event);
        publish(result.reserved() ? "orders.confirmed" : "orders.rejected", result.orderId(), event);
    }

    private void publish(String topic, String key, Object value) {
        try {
            kafka.send(topic, key, mapper.writeValueAsString(value));
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Could not serialize Kafka event", e);
        }
    }
}
