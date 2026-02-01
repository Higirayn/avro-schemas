package com.example.order;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Order Service - микросервис для управления заказами
 * 
 * Этот сервис:
 * - Создает заказы
 * - Обновляет статусы заказов
 * - Отправляет события OrderCreatedEvent и OrderStatusUpdatedEvent в Kafka
 * - Слушает события UserCreatedEvent
 */
@SpringBootApplication
public class OrderApplication {

	public static void main(String[] args) {
		SpringApplication.run(OrderApplication.class, args);
	}

}
