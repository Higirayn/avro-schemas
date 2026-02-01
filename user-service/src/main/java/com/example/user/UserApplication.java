package com.example.user;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * User Service - микросервис для управления пользователями
 * 
 * Этот сервис:
 * - Создает пользователей
 * - Отправляет события UserCreatedEvent в Kafka
 * - Слушает события OrderCreatedEvent и OrderStatusUpdatedEvent
 */
@SpringBootApplication
public class UserApplication {

	public static void main(String[] args) {
		SpringApplication.run(UserApplication.class, args);
	}

}
