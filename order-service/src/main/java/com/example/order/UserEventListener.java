package com.example.order;

import com.example.common.events.UserCreatedEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Слушатель событий от User Service
 * 
 * Этот класс получает события из Kafka топика user-created
 */
@Component
@Slf4j
public class UserEventListener {
    
    /**
     * Обработка события создания пользователя
     * Получает уведомление, когда User Service создает нового пользователя
     */
    @KafkaListener(topics = "user-created", groupId = "order-service-group")
    public void handleUserCreated(UserCreatedEvent event) {
        log.info("👤 Получено событие UserCreatedEvent в Order Service:");
        log.info("   UserId: {}", event.getUserId());
        log.info("   UserName: {}", event.getUserName());
        log.info("   Email: {}", event.getEmail());
        
        // TODO: Здесь можно добавить бизнес-логику, например:
        // - Создание начального профиля заказов для пользователя
        // - Инициализация корзины покупок
        // - Добавление пользователя в систему лояльности
        // - Отправка приветственного письма с информацией о заказах
    }
}
