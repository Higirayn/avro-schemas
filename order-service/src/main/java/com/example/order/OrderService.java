package com.example.order;

import com.example.common.events.OrderCreatedEvent;
import com.example.common.events.OrderStatusUpdatedEvent;
import com.example.common.events.OrderStatus;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Сервис для работы с заказами
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class OrderService {
    
    private final KafkaTemplate<String, OrderCreatedEvent> orderCreatedTemplate;
    private final KafkaTemplate<String, OrderStatusUpdatedEvent> orderStatusTemplate;
    private final Map<String, Order> orders = new ConcurrentHashMap<>();
    
    private static final String ORDER_CREATED_TOPIC = "order-created";
    private static final String ORDER_STATUS_TOPIC = "order-status-updated";
    
    /**
     * Создать новый заказ и отправить событие в Kafka
     */
    public Order createOrder(Order order) {
        order.setId(UUID.randomUUID().toString());
        order.setStatus(Order.OrderStatus.PENDING);
        orders.put(order.getId(), order);
        
        // Отправка события создания заказа в Kafka
        OrderCreatedEvent createdEvent = OrderCreatedEvent.newBuilder()
                .setOrderId(order.getId())
                .setUserId(order.getUserId())
                .setProductName(order.getProductName())
                .setQuantity(order.getQuantity())
                .setAmount(order.getAmount())
                .setTimestamp(System.currentTimeMillis())
                .build();
        
        orderCreatedTemplate.send(ORDER_CREATED_TOPIC, order.getId(), createdEvent)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        log.info("✅ OrderCreatedEvent отправлено в Kafka: orderId={}", order.getId());
                    } else {
                        log.error("❌ Ошибка при отправке OrderCreatedEvent: {}", ex.getMessage());
                }
                });
        
        log.info("📦 Заказ создан: {}", order);
        return order;
    }
    
    /**
     * Обновить статус заказа и отправить событие в Kafka
     */
    public Order updateOrderStatus(String orderId, Order.OrderStatus newStatus) {
        Order order = orders.get(orderId);
        if (order == null) {
            throw new IllegalArgumentException("Заказ не найден: " + orderId);
        }
        
        Order.OrderStatus oldStatus = order.getStatus();
        order.setStatus(newStatus);
        
        // Отправка события обновления статуса в Kafka
        OrderStatusUpdatedEvent statusEvent = OrderStatusUpdatedEvent.newBuilder()
                .setOrderId(orderId)
                .setStatus(convertStatus(newStatus))
                .setTimestamp(System.currentTimeMillis())
                .build();
        
        orderStatusTemplate.send(ORDER_STATUS_TOPIC, orderId, statusEvent)
                .whenComplete((result, ex) -> {
                    if (ex == null) {
                        log.info("✅ OrderStatusUpdatedEvent отправлено в Kafka: orderId={}, status={}", orderId, newStatus);
                    } else {
                        log.error("❌ Ошибка при отправке OrderStatusUpdatedEvent: {}", ex.getMessage());
                    }
                });
        
        log.info("🔄 Статус заказа обновлен: {} -> {}", oldStatus, newStatus);
        return order;
    }
    
    /**
     * Получить заказ по ID
     */
    public Order getOrderById(String id) {
        return orders.get(id);
    }
    
    /**
     * Конвертация локального статуса в статус из Avro схемы
     */
    private OrderStatus convertStatus(Order.OrderStatus status) {
        return OrderStatus.valueOf(status.name());
    }
}
