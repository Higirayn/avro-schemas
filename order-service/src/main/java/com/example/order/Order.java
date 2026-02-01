package com.example.order;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * Модель заказа
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
public class Order {
    private String id;
    private String userId;
    private String productName;
    private int quantity;
    private double amount;
    private OrderStatus status;
    
    /**
     * Статусы заказа
     */
    public enum OrderStatus {
        PENDING,      // Ожидает обработки
        PROCESSING,   // Обрабатывается
        COMPLETED,    // Завершен
        CANCELLED     // Отменен
    }
}
