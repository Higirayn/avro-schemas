package com.example.user;

import com.example.common.events.UserCreatedEvent;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Сервис для работы с пользователями
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class UserService {
    
    private final KafkaTemplate<String, UserCreatedEvent> kafkaTemplate;
    private final Map<String, User> users = new ConcurrentHashMap<>();
    
    private static final String USER_CREATED_TOPIC = "user-created";
    
    /**
     * Создать нового пользователя и отправить событие в Kafka
     */
    public User createUser(User user) {
        user.setId(UUID.randomUUID().toString());
        users.put(user.getId(), user);
        
        // Отправка события в Kafka
        UserCreatedEvent event = UserCreatedEvent.newBuilder()
                .setUserId(user.getId())
                .setUserName(user.getName())
                .setEmail(user.getEmail())
                .setTimestamp(System.currentTimeMillis())
                .build();
        
        kafkaTemplate.send(USER_CREATED_TOPIC, user.getId(), event)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        log.info("✅ UserCreatedEvent отправлено в Kafka: userId={}", user.getId());
                    } else {
                        log.error("❌ Ошибка при отправке UserCreatedEvent: {}", ex.getMessage());
                    }
                });
        
        log.info("👤 Пользователь создан: {}", user);
        return user;
    }
    
    /**
     * Получить пользователя по ID
     */
    public User getUserById(String id) {
        return users.get(id);
    }
}
