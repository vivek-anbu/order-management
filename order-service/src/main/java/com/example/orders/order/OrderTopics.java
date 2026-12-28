package com.example.orders.order;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class OrderTopics {
    @Bean
    NewTopic ordersCreated() {
        return TopicBuilder.name("orders.created").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic inventoryReserved() {
        return TopicBuilder.name("inventory.reserved").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic inventoryRejected() {
        return TopicBuilder.name("inventory.rejected").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic ordersConfirmed() {
        return TopicBuilder.name("orders.confirmed").partitions(3).replicas(1).build();
    }

    @Bean
    NewTopic ordersRejected() {
        return TopicBuilder.name("orders.rejected").partitions(3).replicas(1).build();
    }
}
