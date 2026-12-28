package com.example.orders.notification;

import com.example.orders.events.OrderStatusEvent;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class NotificationListener {
    private final ObjectMapper mapper;
    public NotificationListener(ObjectMapper mapper) { this.mapper = mapper; }

    @KafkaListener(topics = {"orders.confirmed", "orders.rejected"}, groupId = "notification-service")
    public void notifyCustomer(String json) throws JsonProcessingException {
        OrderStatusEvent event = mapper.readValue(json, OrderStatusEvent.class);
        System.out.printf("NOTIFICATION order=%s status=%s reason=%s%n", event.orderId(), event.status(), event.reason());
    }
}
