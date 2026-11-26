package com.email.listener;

// DTO représentant l'événement email reçu de Kafka
import com.email.dto.EmailEvent;
// Service d'idempotence persistante utilisant Redis
import com.email.service.IdempotenceService;
// ObjectMapper Jackson pour la désérialisation JSON
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
// Record Consumer de Kafka avec les métadonnées
import org.apache.kafka.clients.consumer.ConsumerRecord;
// Acknowledgment pour l'ack manuel (manual_immediate)
import org.springframework.kafka.support.Acknowledgment;
// Annotation pour écouter les messages Kafka
import org.springframework.kafka.annotation.KafkaListener;
// Annotation Spring pour marquer un composant
import org.springframework.stereotype.Component;
// Logging SLF4J
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
// Injection de dépendances Spring via constructeur
import org.springframework.beans.factory.annotation.Autowired;

// Composant Spring qui écoute les messages Kafka et gère l'idempotence via Redis
@Component
public class EmailNotificationListener {

    // Logger pour tracer la réception et le traitement des messages
    private static final Logger logger = LoggerFactory.getLogger(EmailNotificationListener.class);
    // ObjectMapper Jackson pour désérialiser les messages JSON
    private static final ObjectMapper objectMapper = new ObjectMapper();
    // Service d'idempotence persistante utilisant Redis pour stocker les eventUuid traités
    private final IdempotenceService idempotenceService;

    /**
     * Constructeur injectant IdempotenceService automatiquement par Spring
     * @param idempotenceService service d'idempotence Redis
     */
    @Autowired
    public EmailNotificationListener(IdempotenceService idempotenceService) {
        this.idempotenceService = idempotenceService;
    }

    /**
     * Écoute les messages sur le topic Kafka configuré
     * Utilise l'acknowledgment manuel pour contrôler la confirmation
     * @param record enregistrement Kafka reçu avec les métadonnées
     * @param ack objet d'acknowledgment pour confirmer manuellement la consommation
     */
    @KafkaListener(topics = "${app.kafka.topic-name}", groupId = "${spring.kafka.consumer.group-id}")
    public void consumeEmailEvent(ConsumerRecord<String, String> record, Acknowledgment ack) {
        // Récupère la valeur (payload JSON) du message
        String value = record.value();
        // Log de la réception du message avec les métadonnées
        logger.info("Message reçu - topic: {}, partition: {}, offset: {}", record.topic(), record.partition(), record.offset());

        EmailEvent emailEvent;
        try {
            // Désérialise le payload JSON en objet EmailEvent
            emailEvent = objectMapper.readValue(value, EmailEvent.class);
        } catch (JsonProcessingException e) {
            // Erreur de désérialisation : ack pour éviter le reprocessing d'un message malformé
            logger.error("Échec de désérialisation du message à l'offset {}: {}", record.offset(), e.getMessage());
            ack.acknowledge();
            return;
        }

        // Vérifie l'idempotence via Redis (persistante entre redémarrages)
        if (idempotenceService.isDuplicate(emailEvent.eventUuid())) {
            // Message déjà traité : ack sans reprocessing
            logger.warn("Événement déjà traité (idempotence Redis) - eventUuid: {}, offset: {}", emailEvent.eventUuid(), record.offset());
            ack.acknowledge();
            return;
        }

        try {
            // Traite l'événement email
            processEmailEvent(emailEvent);
        } catch (Exception e) {
            try {
                idempotenceService.release(emailEvent.eventUuid());
            } catch (Exception releaseException) {
                e.addSuppressed(releaseException);
            }
            logger.error("Erreur lors du traitement du message à l'offset {}", record.offset(), e);
            throw new IllegalStateException("Échec du traitement de l'événement email", e);
        }

        // Confirme uniquement après le succès du traitement
        ack.acknowledge();
        logger.info("Événement email traité avec succès - eventUuid: {}", emailEvent.eventUuid());
    }

    /**
     * Traite l'événement email (envoi de l'email de notification)
     * @param emailEvent événement email contenant les données de la réservation
     */
    void processEmailEvent(EmailEvent emailEvent) {
        // Log des détails de l'événement à traiter
        logger.info("Traitement de l'événement email - eventUuid: {}, producer: {}, eventTime: {}",
                emailEvent.eventUuid(),
                emailEvent.producer(),
                emailEvent.eventTime());
        // Log du corps du message
        logger.info("Message body: {}", emailEvent.messageBody());
        // Log des données de la réservation
        logger.info("Données de réservation: {}", emailEvent.data());
        // TODO: Intégrer le service d'envoi d'email réel (ex: SendGrid, AWS SES)
        // Pour l'instant, le traitement se limite au logging des données reçues
    }
}
