package com.email;

// Annotation Spring Boot pour l'auto-configuration de l'application
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

// Classe principale de l'application Notification Service
// Le @KafkaListener a été déplacé vers EmailNotificationListener dédié
@SpringBootApplication
public class FlightNotificationApplication {

	// Point d'entrée de l'application Spring Boot
	public static void main(String[] args) {
		SpringApplication.run(FlightNotificationApplication.class, args);
	}
}
