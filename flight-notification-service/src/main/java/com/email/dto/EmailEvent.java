package com.email.dto;

// Record Java représentant la structure JSON d'un événement email reçu de Kafka
// Correspond au format produit par EmailBuilders.buildEmailEvent() du Booking Service
public record EmailEvent(
        // Identifiant unique stable de l'événement pour l'idempotence du consumer
        String eventUuid,
        // Corps du message affiché dans l'email de notification
        String messageBody,
        // Nom du service producteur de l'événement (flight-booking-service)
        String producer,
        // Timestamp de création de l'événement au format ISO-8601
        String eventTime,
        // Payload JSON contenant les données de la réservation
        String data
) {}
