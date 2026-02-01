package com.example.user;

import com.example.common.events.OrderCreatedEvent;
import com.example.common.events.OrderStatusUpdatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Слушатель событий от Order Service
 * 
 * Этот класс получает события из Kafka топиков, связанных с заказами
 */
@Component
@Slf4j
public class OrderEventListener {
    
    /**
     * Обработка события создания заказа
     * Получает уведомление, когда Order Service создает новый заказ
     */
    @KafkaListener(topics = "order-created", groupId = "user-service-group")
    public void handleOrderCreated(OrderCreatedEvent event) {
        log.info("📦 Получено событие OrderCreatedEvent в User Service:");
        log.info("   OrderId: {}", event.getOrderId());
        log.info("   UserId: {}", event.getUserId());
        log.info("   Product: {}", event.getProductName());
        log.info("   Quantity: {}", event.getQuantity());
        log.info("   Amount: {}", event.getAmount());
        
        // TODO: Здесь можно добавить бизнес-логику, например:
        // - Обновление статистики пользователя
        // - Отправка уведомления пользователю
        // - Обновление истории заказов пользователя
    }
    
    /**
     * Обработка события обновления статуса заказа
     * Получает уведомление, когда Order Service изменяет статус заказа
     */
    @KafkaListener(topics = "order-status-updated", groupId = "user-service-group")
    public void handleOrderStatusUpdated(OrderStatusUpdatedEvent event) {
        log.info("🔄 Получено событие OrderStatusUpdatedEvent в User Service:");
        log.info("   OrderId: {}", event.getOrderId());
        log.info("   Status: {}", event.getStatus());
        
        // TODO: Здесь можно добавить логику:
        // - Уведомление пользователя об изменении статуса заказа
        // - Отправка email/SMS пользователю
        // - Обновление дашборда пользователя
    }
}
