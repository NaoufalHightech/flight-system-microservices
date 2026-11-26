package com.flight.booking.builders;

// ObjectMapper Jackson pour la sérialisation JSON
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.time.Instant;
import java.util.Map;

// Classe utilitaire finale pour construire les événements email
// Le constructeur privé empêche l'instanciation
public final class EmailBuilders {
    // Nom de l'application productrice de l'événement
    private static final String APPLICATION_NAME = "flight-booking-service";
    // Corps du message affiché dans l'email
    private static final String MESSAGE_BODY = "Your flight booking is Pending";
    // Instance Jackson pour sérialiser les objets en JSON
    private static final ObjectMapper objectMapper = new ObjectMapper();

    // Constructeur privé pour empêcher la création d'instances
    private EmailBuilders() {
    }

    /**
     * Construit un événement email en JSON à partir du payload et de l'eventUuid
     * @param payload JSON contenant les données de la réservation
     * @param eventUuid identifiant unique stable pour l'idempotence
     * @return chaîne JSON représentant l'événement email
     * @throws RuntimeException si la sérialisation échoue
     */
    public static String buildEmailEvent(final String payload, final String eventUuid) {
        // Capture l'heure actuelle pour le timestamp de l'événement
        Instant now = Instant.now();
        // Tente de sérialiser l'objet EmailEvent en JSON
        try {
            return objectMapper.writeValueAsString(
                    // Crée un nouvel événement email avec l'eventUuid stable
                    new EmailEvent(eventUuid, MESSAGE_BODY,
                            APPLICATION_NAME, now.toString(), payload));
        } catch (JsonProcessingException e) {
            // En cas d'erreur de sérialisation, lance une RuntimeException
            throw new RuntimeException("Échec de la sérialisation de l'événement email", e);
        }
    }

    /**
     * Record représentant la structure JSON d'un événement email
     * @param eventUuid identifiant unique stable pour l'idempotence du consumer
     * @param messageBody corps du message affiché dans l'email
     * @param producer nom du service producteur de l'événement
     * @param eventTime timestamp de création de l'événement
     * @param data payload JSON contenant les données de la réservation
     */
    private record EmailEvent(
            String eventUuid,
            String messageBody,
            String producer,
            String eventTime,
            String data
    ) {}
}
