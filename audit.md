# Audit — Flight Booking System

**Date :** 12 novembre 2026  
**Auteur :** Junie  
**Module concerné :** `flight-booking-service` — Pattern Outbox / EmailService  

---

## Anomalie n°1 : Absence de mécanisme de reprise des événements Outbox en échec

### Gravité : **Élevée**

### Constat

Le scheduler `EmailService.sendEmail()` sélectionne exclusivement les événements dont le statut est `PENDING` :

```java
List<Outbox> outboxes = outboxRepo.findAllByStatus(PENDING, Limit.of(BATCH_SIZE));
```

En cas d'indisponibilité de Kafka (broker down, réseau coupé, etc.), le callback asynchrone passe immédiatement l'événement à `FAILED` :

```java
} else {
    log.error("Échec d'envoi du message - eventUuid: {}, error: {}",
            outbox.getEventUuid(), throwable.getMessage());
    updateOutboxStatus(outbox.getId(), FAILED);
}
```

L'entité `Outbox` ne contient aucun champ dédié au retry :

| Champ existant | Type | Rôle |
|---|---|---|
| `id` | `Long` | Identifiant primaire |
| `type` | `String` | Type d'événement |
| `payload` | `JSON` | Données de l'événement |
| `status` | `String` | `PENDING` / `SENT` / `FAILED` |
| `topic` | `String` | Topic Kafka cible |
| `event_uuid` | `String` | Identifiant unique (idempotence consumer) |
| `created_at` | `timestamp` | Date de création |

**Champs manquants :** `retry_count`, `next_retry_at`, `last_error`, `updated_at`.

### Conséquence

- L'événement marqué `FAILED` n'est plus jamais sélectionné par les exécutions suivantes du scheduler.
- La notification associée à la réservation **ne sera jamais publiée**.
- Aucune visibilité sur le nombre d'échecs, la dernière erreur, ou la date du dernier essai.
- En production, cela entraîne une **perte silencieuse de notifications** — le client a réservé mais ne reçoit jamais de confirmation.

### Scénario de reproduction

```powershell
# 1. Arrêter Kafka
docker-compose -f docker\docker-compose.yml stop kafka-1 kafka-2 kafka-3

# 2. Créer une réservation (Outbox PERSISTÉE, Kafka INDISPONIBLE)
curl -X POST http://localhost:8086/api/flights/bookings `
  -H "Content-Type: application/json" `
  -d '{"userId": 1, "flightId": 1}'

# 3. Attendre l'exécution du scheduler (10s)
# → Le callback échoue et passe le statut à FAILED

# 4. Vérifier le statut
psql -h localhost -p 5433 -U db_user -d flight-booking `
  -c "SELECT id, status, event_uuid FROM outbox ORDER BY id DESC LIMIT 1;"
# Résultat : status = FAILED

# 5. Redémarrer Kafka
docker-compose -f docker\docker-compose.yml start kafka-1 kafka-2 kafka-3

# 6. Le scheduler ne sélectionne que PENDING → l'événement FAILED est ignoré
# → La notification n'est JAMAIS envoyée
```

---

## Proposition de solution

### Principe

Mettre en place une stratégie de retry contrôlée avec :
1. **Compteur de tentatives** (`retry_count`) — limite le nombre de retries.
2. **Temporisation avec backoff exponentiel** (`next_retry_at`) — espacement croissant entre les tentatives.
3. **Stockage de la dernière erreur** (`last_error`) — traçabilité des échecs.
4. **Dead Letter** après épuisement des retries — les événements définitivement échoués sont isolés pour traitement manuel ou alerting.

### 1. Schéma de base de données

Ajouter les colonnes de retry à la table `outbox` :

```sql
-- Migration Flyway : V3_4__ADD_RETRY_COLUMNS.sql

ALTER TABLE outbox
    ADD COLUMN retry_count INT NOT NULL DEFAULT 0,
    ADD COLUMN next_retry_at TIMESTAMP,
    ADD COLUMN last_error TEXT,
    ADD COLUMN updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP;

-- Index pour la sélection efficace des événements prêts au retry
CREATE INDEX idx_outbox_next_retry_at ON outbox(next_retry_at) WHERE status = 'RETRY';
```

### 2. Nouvelle entité Outbox

```java
@Entity
@Table(name = "outbox")
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class Outbox {

    @Id
    @GeneratedValue(strategy = GenerationType.SEQUENCE, generator = "outbox_id_gen")
    @SequenceGenerator(name = "outbox_id_gen", sequenceName = "outbox_id_seq", allocationSize = 1)
    private Long id;

    private String type;

    @Type(JsonType.class)
    @Column(columnDefinition = "json")
    private String payload;

    private String status;

    private String topic;

    @Column(name = "event_uuid", nullable = false, unique = true)
    private String eventUuid;

    // --- Nouveaux champs de retry ---
    @Column(name = "retry_count", nullable = false)
    @Builder.Default
    private Integer retryCount = 0;

    @Column(name = "next_retry_at")
    private LocalDateTime nextRetryAt;

    @Column(name = "last_error", length = 1000)
    private String lastError;

    @Column(name = "created_at", updatable = false)
    private LocalDateTime createdAt;

    @Column(name = "updated_at")
    private LocalDateTime updatedAt;
}
```

### 3. Nouveaux statuts

| Statut | Signification |
|---|---|
| `PENDING` | En attente de première tentative |
| `SENT` | Envoyé avec succès sur Kafka |
| `RETRY` | Échec temporaire — en attente de prochaine tentative |
| `DEAD_LETTER` | Échec définitif après épuisement des retries |

### 4. Logique de retry dans EmailService

```java
@Service
@RequiredArgsConstructor
@Slf4j
public class EmailService {

    private final KafkaTemplate<String, String> kafkaTemplate;
    private final OutboxRepo outboxRepo;

    private static final String PENDING = "PENDING";
    private static final String SENT = "SENT";
    private static final String RETRY = "RETRY";
    private static final String DEAD_LETTER = "DEAD_LETTER";

    private static final int BATCH_SIZE = 10;
    private static final int MAX_RETRIES = 5;
    private static final long INITIAL_BACKOFF_SECONDS = 30;

    @Scheduled(fixedDelay = 10000)
    public void sendEmail() {
        // Sélectionne PENDING + RETRY dont next_retry_at <= maintenant
        List<Outbox> outboxes = outboxRepo.findReadyForPublish(Limit.of(BATCH_SIZE));
        log.info("Nombre d'événements à traiter: {}", outboxes.size());

        for (Outbox outbox : outboxes) {
            var event = EmailBuilders.buildEmailEvent(outbox.getPayload(), outbox.getEventUuid());
            log.info("Envoi de l'événement email (tentative {}) - eventUuid: {}",
                    outbox.getRetryCount() + 1, outbox.getEventUuid());

            CompletableFuture<SendResult<String, String>> future =
                    kafkaTemplate.send(outbox.getTopic(), outbox.getEventUuid(), event);

            future.whenComplete((result, throwable) -> {
                if (throwable == null) {
                    log.info("Message envoyé avec succès - eventUuid: {}, partition: {}, offset: {}",
                            outbox.getEventUuid(),
                            result.getRecordMetadata().partition(),
                            result.getRecordMetadata().offset());
                    updateOutboxStatus(outbox.getId(), SENT, null);
                } else {
                    // Incrémente le compteur et calcule le backoff exponentiel
                    int newRetryCount = outbox.getRetryCount() + 1;
                    String errorMsg = throwable.getMessage();

                    if (newRetryCount >= MAX_RETRIES) {
                        // Échec définitif → Dead Letter
                        log.error("Dead Letter - eventUuid: {} après {} tentatives. Erreur: {}",
                                outbox.getEventUuid(), MAX_RETRIES, errorMsg);
                        updateOutboxStatus(outbox.getId(), DEAD_LETTER, errorMsg);
                    } else {
                        // Backoff exponentiel : 30s, 60s, 120s, 240s, 480s
                        long backoffSeconds = INITIAL_BACKOFF_SECONDS * (1L << (newRetryCount - 1));
                        LocalDateTime nextRetryAt = LocalDateTime.now()
                                .plusSeconds(backoffSeconds);
                        log.warn("Retry planifié ({}/{}) - eventUuid: {}, nextRetryAt: {}, error: {}",
                                newRetryCount, MAX_RETRIES, outbox.getEventUuid(),
                                nextRetryAt, errorMsg);
                        updateOutboxStatus(outbox.getId(), RETRY, errorMsg,
                                newRetryCount, nextRetryAt);
                    }
                }
            });
        }
    }

    @Transactional
    public void updateOutboxStatus(Long outboxId, String status, String lastError) {
        updateOutboxStatus(outboxId, status, lastError, null, null);
    }

    @Transactional
    public void updateOutboxStatus(Long outboxId, String status, String lastError,
                                    Integer retryCount, LocalDateTime nextRetryAt) {
        outboxRepo.findById(outboxId).ifPresent(outbox -> {
            outbox.setStatus(status);
            if (lastError != null) outbox.setLastError(lastError);
            if (retryCount != null) outbox.setRetryCount(retryCount);
            if (nextRetryAt != null) outbox.setNextRetryAt(nextRetryAt);
            outbox.setUpdatedAt(LocalDateTime.now());
            outboxRepo.save(outbox);
            log.debug("Statut Outbox mis à jour - id: {}, status: {}, retryCount: {}",
                    outboxId, status, outbox.getRetryCount());
        });
    }
}
```

### 5. Nouvelle requête repository

```java
public interface OutboxRepo extends JpaRepository<Outbox, Long> {

    List<Outbox> findAllByStatus(String status, Limit limit);

    // Sélectionne les événements prêts à être publiés :
    // - PENDING (première tentative)
    // - RETRY dont next_retry_at <= maintenant
    @Query(value = """
            SELECT * FROM outbox
            WHERE (status = 'PENDING')
               OR (status = 'RETRY' AND next_retry_at <= CURRENT_TIMESTAMP)
            ORDER BY created_at ASC
            """, nativeQuery = true)
    List<Outbox> findReadyForPublish(Limit limit);

    // Pour le monitoring des dead letters
    List<Outbox> findAllByStatusOrderByCreatedAtAsc(String status);
}
```

### 6. Monitoring et alerting

Requête de supervision des événements en échec :

```sql
-- Dead Letters en attente de traitement manuel
SELECT id, event_uuid, type, retry_count, last_error, created_at, updated_at
FROM outbox
WHERE status = 'DEAD_LETTER'
ORDER BY updated_at DESC;

-- Événements en cours de retry
SELECT id, event_uuid, retry_count, next_retry_at, last_error
FROM outbox
WHERE status = 'RETRY'
ORDER BY next_retry_at ASC;
```

Un endpoint `/api/outbox/dead-letters` peut exposer les événements morts pour traitement manuel (replay, investigation, etc.).

### 7. Diagramme de flux corrigé

```
┌─────────────┐     ┌──────────┐     ┌──────────────┐     ┌─────────┐
│   PENDING   │────>│  Envoi   │────>│   Succès     │────>│   SENT  │
└─────────────┘     │  Kafka   │     └──────────────┘     └─────────┘
                     └────┬─────┘
                          │ Échec
                          ▼
                   ┌──────────────┐
                   │ retry_count  │──── Max retries ? ──── Oui ──> DEAD_LETTER
                   │  < max ?     │
                   └──────┬───────┘
                          │ Non
                          ▼
                    ┌───────────┐
                    │   RETRY   │── Backoff exponentiel
                    │ + backoff │── 30s → 60s → 120s → 240s → 480s
                    └───────────┘
```

---

## Résumé des changements requis

| Composant | Modification |
|---|---|
| `Outbox.java` | Ajouter `retryCount`, `nextRetryAt`, `lastError`, `updatedAt` |
| `OutboxRepo.java` | Ajouter `findReadyForPublish()` avec requête native |
| `EmailService.java` | Gérer les statuts `RETRY` et `DEAD_LETTER`, backoff exponentiel |
| `V3_4__ADD_RETRY_COLUMNS.sql` | Migration Flyway pour les nouvelles colonnes |
| Monitoring | Endpoint `/api/outbox/dead-letters` et alerting sur DEAD_LETTER |

---

*Fin de l'anomalie n°1. Ce document sera mis à jour au fur et à mesure des nouvelles anomalies identifiées.*

---

## Anomalie n°2 : Publication en double d'un même événement par plusieurs instances

### Gravité : **Moyenne**

### Constat

Le scheduler `EmailService.sendEmail()` utilise une requête de sélection sans verrouillage :

```java
List<Outbox> outboxes = outboxRepo.findAllByStatus(PENDING, Limit.of(BATCH_SIZE));
```

En présence de plusieurs instances du `flight-booking-service`, chaque instance exécute indépendamment cette requête et récupère les **mêmes lignes** PENDING.

Le repository `OutboxRepo.java` ne contient aucune méthode utilisant `SELECT ... FOR UPDATE` ou un mécanisme de verrou de ligne :

```java
public interface OutboxRepo extends JpaRepository<Outbox, Long> {
    List<Outbox> findAllByStatus(String status, Limit limit);
}
```

### Scénario de concurrence

```
Temps  Instance A                          Instance B              PostgreSQL
─────  ──────────                          ──────────              ────────────
t0     findAllByStatus(PENDING) ──────────>                     →  Retourne [evt-7, evt-8, ...]
       reçoit [evt-7, evt-8, ...]

t1                                                       findAllByStatus(PENDING) ──>  Retourne [evt-7, evt-8, ...]
                                                                                reçoit [evt-7, evt-8, ...]

t2     kafkaTemplate.send(evt-7) ──────────────────────>  Kafka ←─ kafkaTemplate.send(evt-7)
       (partition 0, offset 12)                                    (partition 0, offset 13)

t3     updateOutboxStatus(7, SENT) ──────────────────>  DB
                                                       updateOutboxStatus(7, SENT) ──>  DB
                                                       (aucun conflit, les deux écrivent SENT)
```

### Conséquence

- Le même événement est publié **deux fois** dans le topic Kafka.
- Le notification-service recevra deux messages avec le même `eventUuid`.
- **Atténuation partielle** : l'idempotence Redis côté consumer (`IdempotenceService.isDuplicate()`) empêche le double traitement de la notification. La notification n'est envoyée qu'une fois.
- **Risque résiduel** : même si la notification n'est pas dupliquée, le double envoi sur Kafka génère du trafic inutile, pollue les logs, et augmente la charge sur le consumer qui doit vérifier et rejeter chaque duplicata.
- En l'absence de Redis (maintenance, panne), le double traitement serait effectif.

### Scénario de reproduction

```powershell
# 1. Démarrer deux instances du booking-service
$env:SERVER_PORT="8086"
java -jar flight-booking-service.jar &  # Instance A

$env:SERVER_PORT="8087"
java -jar flight-booking-service.jar &  # Instance B

# 2. Créer une réservation
curl -X POST http://localhost:8086/api/flights/bookings `
  -H "Content-Type: application/json" `
  -d '{"userId": 1, "flightId": 1}'

# 3. Attendre l'exécution du scheduler (~10s)
# 4. Vérifier les offsets Kafka pour le même eventUuid
# → Deux messages avec la même clé eventUuid dans le topic

# 5. Vérifier les logs des deux instances
# → Les deux instances loguent "Message envoyé avec succès" pour le même eventUuid
```

---

## Proposition de solution

### Principe

Utiliser `SELECT ... FOR UPDATE SKIP LOCKED` de PostgreSQL pour distribuer atomiquement les événements entre les instances. C'est le mécanisme natif de PostgreSQL pour les files d'attente multi-worker : la première instance qui verrouille une ligne l'exclut des autres instances, et `SKIP LOCKED` évite que les autres instances bloquent sur les lignes déjà verrouillées.

### 1. Nouvelle requête repository avec verrou de ligne

```java
public interface OutboxRepo extends JpaRepository<Outbox, Long> {

    List<Outbox> findAllByStatus(String status, Limit limit);

    // Sélectionne et verrouille atomiquement les événements prêts à être publiés.
    // SKIP LOCKED évite de bloquer sur les lignes verrouillées par une autre instance.
    @Modifying
    @Query(value = """
            SELECT * FROM outbox
            WHERE (status = 'PENDING')
               OR (status = 'RETRY' AND next_retry_at <= CURRENT_TIMESTAMP)
            ORDER BY created_at ASC
            FOR UPDATE SKIP LOCKED
            """, nativeQuery = true)
    List<Outbox> findAndLockReadyForPublish(Limit limit);
}
```

### 2. Modification de EmailService

Remplacer `findAllByStatus(PENDING)` par `findAndLockReadyForPublish()` dans une transaction unique qui couvre la sélection, la publication Kafka, et la mise à jour du statut :

```java
@Transactional
public void sendEmail() {
    // Sélectionne et verrouille atomiquement les événements
    List<Outbox> outboxes = outboxRepo.findAndLockReadyForPublish(Limit.of(BATCH_SIZE));
    log.info("Nombre d'événements à traiter: {}", outboxes.size());

    for (Outbox outbox : outboxes) {
        var event = EmailBuilders.buildEmailEvent(outbox.getPayload(), outbox.getEventUuid());
        log.info("Envoi de l'événement email (tentative {}) - eventUuid: {}",
                outbox.getRetryCount() + 1, outbox.getEventUuid());

        // Publication synchrone dans la transaction pour garantir l'exclusivité
        SendResult<String, String> result = kafkaTemplate.send(
                outbox.getTopic(), outbox.getEventUuid(), event).get();

        log.info("Message envoyé avec succès - eventUuid: {}, partition: {}, offset: {}",
                outbox.getEventUuid(),
                result.getRecordMetadata().partition(),
                result.getRecordMetadata().offset());

        // Mise à jour du statut dans la même transaction
        outbox.setStatus(SENT);
        outbox.setUpdatedAt(LocalDateTime.now());
        outboxRepo.save(outbox);
    }
}
```

### 3. Diagramme de flux avec verrouillage

```
Instance A                          PostgreSQL                    Instance B
─────────                          ──────────                    ──────────
findAndLockReadyForPublish ──>  Verrouille evt-7, evt-8       findAndLockReadyForPublish ──>
                              Retourne [evt-7, evt-8]              SKIP LOCKED → retourne []
                              (lignes verrouillées)
kafkaTemplate.send(evt-7) ──>  Kafka
updateOutboxStatus(7, SENT) ──>  DB
commit ──────────────────────>  Déverrouille
                                                        findAndLockReadyForPublish ──>  Retourne [evt-7, evt-8]
                                                        (désormais disponibles)
```

### 4. Avantages de cette approche

| Aspect | Sans verrou (actuel) | Avec SKIP LOCKED |
|---|---|---|
| Double publication | Possible | Impossible |
| Blocage entre instances | N/A (pas de verrou) | Non (SKIP LOCKED) |
| Complexité | Faible | Faible (SQL natif) |
| Dépendances externes | Aucune | Aucune |
| Idempotence consumer | Nécessaire (déjà en place) | Toujours nécessaire (protection Kafka replay) |

### 5. Résumé des changements requis

| Composant | Modification |
|---|---|
| `OutboxRepo.java` | Ajouter `findAndLockReadyForPublish()` avec `FOR UPDATE SKIP LOCKED` |
| `EmailService.java` | Remplacer `findAllByStatus(PENDING)` par `findAndLockReadyForPublish()`, exécuter dans `@Transactional`, publication synchrone |

---

*Fin de l'anomalie n°2. Ce document sera mis à jour au fur et à mesure des nouvelles anomalies identifiées.*
