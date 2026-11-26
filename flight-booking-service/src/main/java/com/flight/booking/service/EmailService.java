package com.flight.booking.service;

// Builder pour construire les événements email en JSON
import com.flight.booking.builders.EmailBuilders;
// Entité Outbox stockant les événements en attente
import com.flight.booking.entity.Outbox;
// Repository pour accéder aux événements Outbox
import com.flight.booking.repo.OutboxRepo;
// Injection automatique des dépendances finales
import lombok.RequiredArgsConstructor;
// Annotation Lombok pour le logger SLF4J
import lombok.extern.slf4j.Slf4j;
// Limite de résultats pour les requêtes JPA
import org.springframework.data.domain.Limit;
// Template Kafka pour envoyer des messages asynchrones
import org.springframework.kafka.core.KafkaTemplate;
// Annotation pour les méthodes planifiées périodiquement
import org.springframework.scheduling.annotation.Scheduled;
// Annotation Spring pour marquer un service
import org.springframework.stereotype.Service;
// Transaction Spring pour la persistance atomique
import org.springframework.transaction.annotation.Transactional;

import java.util.List;
import java.util.concurrent.CompletableFuture;

// Service qui consomme les événements Outbox PENDING et les publie sur Kafka
@Service
@RequiredArgsConstructor
@Slf4j
public class EmailService {
    // Template Kafka injecté pour envoyer des messages
    private final KafkaTemplate<String, String> kafkaTemplate;
    // Repository pour lire et mettre à jour les entrées Outbox
    private final OutboxRepo outboxRepo;

    // Statut indiquant que l'événement est en attente d'envoi
    private static final String PENDING = "PENDING";
    // Statut indiquant que l'événement a été envoyé avec succès
    private static final String SENT = "SENT";
    // Statut indiquant que l'envoi a échoué après retries
    private static final String FAILED = "FAILED";
    // Taille du batch de messages traités à chaque exécution
    private static final int BATCH_SIZE = 10;

    /**
     * Méthode planifiée qui s'exécute toutes les 10 secondes
     * Récupère les événements PENDING et les publie sur Kafka
     */
    @Scheduled(fixedDelay = 10000)
    public void sendEmail() {
        // Récupère les 10 premiers événements en attente
        List<Outbox> outboxes = outboxRepo.findAllByStatus(PENDING, Limit.of(BATCH_SIZE));
        // Log du nombre d'événements à traiter
        log.info("Nombre d'événements à traiter: {}", outboxes.size());

        // Parcourt chaque événement en attente
        for (Outbox outbox : outboxes) {
            // Construit le message JSON à partir du payload Outbox
            var event = EmailBuilders.buildEmailEvent(outbox.getPayload(), outbox.getEventUuid());
            // Log de l'événement avant envoi
            log.info("Envoi de l'événement email - eventUuid: {}, topic: {}", outbox.getEventUuid(), outbox.getTopic());

            // Envoie le message sur Kafka de manière asynchrone avec callback
            CompletableFuture<org.springframework.kafka.support.SendResult<String, String>> future =
                    kafkaTemplate.send(outbox.getTopic(), outbox.getEventUuid(), event);

            // Attache les callbacks de succès et d'échec à la future
            future.whenComplete((result, throwable) -> {
                if (throwable == null) {
                    // Succès : log des métadonnées du message envoyé
                    log.info("Message envoyé avec succès - eventUuid: {}, partition: {}, offset: {}",
                            outbox.getEventUuid(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                    // Met à jour le statut à SENT dans la transaction
                    updateOutboxStatus(outbox.getId(), SENT);
                } else {
                    // Échec : log de l'erreur et mise à jour du statut à FAILED
                    log.error("Échec d'envoi du message - eventUuid: {}, error: {}",
                            outbox.getEventUuid(), throwable.getMessage());
                    updateOutboxStatus(outbox.getId(), FAILED);
                }
            });
        }
    }

    /**
     * Met à jour le statut d'une entrée Outbox de manière transactionnelle
     * @param outboxId identifiant de l'entrée Outbox
     * @param status nouveau statut (SENT ou FAILED)
     */
    @Transactional
    public void updateOutboxStatus(Long outboxId, String status) {
        // Recherche l'entrée Outbox par son identifiant
        outboxRepo.findById(outboxId).ifPresent(outbox -> {
            // Définit le nouveau statut
            outbox.setStatus(status);
            // Persiste la modification dans la base de données
            outboxRepo.save(outbox);
            // Log de la mise à jour
            log.debug("Statut Outbox mis à jour - id: {}, status: {}", outboxId, status);
        });
    }
}
