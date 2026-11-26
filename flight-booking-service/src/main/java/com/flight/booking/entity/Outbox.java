package com.flight.booking.entity;

// Type JSON pour le champ payload avec Hibernate
import io.hypersistence.utils.hibernate.type.json.JsonType;
// Annotations JPA pour la persistance
import jakarta.persistence.*;
// Annotations Lombok pour générer les getters, setters, constructeurs
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;
// Annotation Hibernate pour le type JSON personnalisé
import org.hibernate.annotations.Type;

// Entité JPA mappée à la table outbox
@Entity
@Table(name = "outbox")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Outbox {

    // Identifiant primaire généré par séquence
    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "outbox_id_gen")
    @SequenceGenerator(name = "outbox_id_gen", sequenceName = "outbox_id_seq", allocationSize = 1)
    private Long id;

    // Type d'événement (ex: BOOKING_INITIATED)
    private String type;

    // Payload JSON contenant les données de l'événement
    @Type(JsonType.class)
    @Column(columnDefinition = "json")
    private String payload;

    // Statut de l'événement (PENDING, SENT, FAILED)
    private String status;

    // Nom du topic Kafka cible
    private String topic;

    // Identifiant unique stable de l'événement pour l'idempotence du consumer
    @Column(name = "event_uuid", nullable = false, unique = true)
    private String eventUuid;
}