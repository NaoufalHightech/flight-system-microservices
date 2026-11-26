---
sessionId: session-261112-171518-17f0
---

# Contexte & Objectifs

### Contexte

Deux anomalies ont été identifiées dans le pattern Transactional Outbox du `flight-booking-service` :

1. **Anomalie n°1 (Gravité élevée)** : Les événements Outbox qui échouent (Kafka indisponible) sont marqués `FAILED` et **jamais repris**. La notification associée à une réservation est perdue silencieusement.
2. **Anomalie n°2 (Gravité moyenne)** : Deux instances du `EmailService` peuvent sélectionner et publier simultanément le même événement Outbox, provoquant un doublon dans Kafka.

### Objectif

Implémenter :
1. Un mécanisme de retry contrôlé avec backoff exponentiel et Dead Letter.
2. Un mécanisme de **claim PostgreSQL** (statut `PROCESSING` + `claimed_by` + `claimed_at`) pour empêcher le double traitement multi-instance, avec reprise automatique des événements orphelins après crash.

**En conservant l'architecture actuelle** :
- Scheduler `@Scheduled` dans `EmailService`
- Callback asynchrone via `CompletableFuture.whenComplete()`
- Mise à jour transactionnelle du statut via `@Transactional`
- Repository JPA avec requêtes natives

### Contraintes
- Ne pas modifier le pattern Outbox existant (réservation + Outbox dans la même transaction)
- Ne pas toucher au notification-service (l'idempotence Redis y est déjà en place)
- Conserver les constantes de statut comme des `String` (pas d'énumération pour rester minimal)
- Utiliser Flyway pour les migrations DB (convention `V3_X__`)
- PostgreSQL comme mécanisme **principal** de coordination (pas de dépendance à Redis pour la concurrence)
- L'idempotence du consumer (`notification-service`) reste la protection finale contre les doublons Kafka (livraison at-least-once)

# Technical Design

### Fichiers existants (vérifiés)

| Fichier | Lignes | État actuel |
|---|---|---|
| `Outbox.java` | 47 | 6 champs : `id`, `type`, `payload`, `status`, `topic`, `eventUuid`. Annotations : `@Entity`, `@Data`, `@Builder`, `@NoArgsConstructor`, `@AllArgsConstructor` |
| `OutboxRepo.java` | 12 | 1 méthode : `findAllByStatus(String status, Limit limit)` |
| `EmailService.java` | 106 | Scheduler `@Scheduled(fixedDelay = 10000)`, statuts `PENDING`, `SENT`, `FAILED`, callback `whenComplete()` |
| `V3_2__CREATE_OUTBOX_TABLE.sql` | 8 | Table `outbox` avec `id serial`, `type`, `payload json`, `status`, `topic`, `created_at` |
| `V3_3__ADD_EVENT_UUID.sql` | 7 | Ajout `event_uuid` + index unique |
| `RedisConfig.java` | 26 | `JedisConnectionFactory` + `RedisTemplate<String, Object>` déjà configurés |
| `RedisClient.java` | 50 | Wrapper `get()`, `set()`, `replace()`, `setAndGet()` — pas de `setIfAbsent()` |

### Architecture cible : Claim PostgreSQL + Retry

Le mécanisme de concurrence repose sur PostgreSQL comme système principal. Chaque événement est **claimé atomiquement** via `UPDATE ... FOR UPDATE SKIP LOCKED` dans une transaction courte. Le statut passe à `PROCESSING` avec un identifiant de propriétaire (`claimed_by`) et un horodatage (`claimed_at`). Les événements orphelins (crash de l'instance) sont repris automatiquement après expiration du claim.

**Flux complet :**
```mermaid
graph LR
  A[Scheduler sendEmail] --> B[claimReadyEvents transactionnelle]
  B --> C{Ligne disponible ?}
  C -->|Oui PROCESSING| D[Publier sur Kafka]
  C -->|Non SKIP LOCKED| E[Passer à l'événement suivant]
  D --> F{Callback succès ?}
  F -->|Oui| G[UPDATE SET status=SENT]
  F -->|Non| H[UPDATE SET status=RETRY/DEAD_LETTER]
  H --> I[Backoff exponentiel]
  J[Scheduler reclaimOrphans] --> K[UPDATE PROCESSING expirés → RETRY]
```

### Statuts et cycle de vie

| Statut | Signification |
|---|---|
| `PENDING` | En attente de première tentative |
| `PROCESSING` | Claimé par une instance — en cours de publication |
| `SENT` | Envoyé avec succès sur Kafka |
| `RETRY` | Échec temporaire — en attente de prochaine tentative |
| `DEAD_LETTER` | Échec définitif après épuisement des retries |

### Correction 1 : Calcul du nombre de tentatives

**Problème identifié :** Avec `retryCount >= MAX_RETRIES` (c'est-à-dire `>= 5`), le 5ème échec passe directement à `DEAD_LETTER`. Le délai de 480 secondes n'est jamais utilisé.

**Solution :** La condition devient `newRetryCount > MAX_RETRIES` (c'est-à-dire `> 5`). Le 6ème échec passe à `DEAD_LETTER`.

| Échec | retryCount | Statut | Backoff |
|---|---|---|---|
| 1 | 1 | RETRY | 30 s |
| 2 | 2 | RETRY | 60 s |
| 3 | 3 | RETRY | 120 s |
| 4 | 4 | RETRY | 240 s |
| 5 | 5 | RETRY | 480 s |
| 6 | 6 | DEAD_LETTER | — |

**Plafond de backoff :** `MAX_BACKOFF_SECONDS = 600` (10 minutes) pour éviter des délais démesurés si la politique évolue.

### Correction 2 : Claim PostgreSQL — mécanisme principal de concurrence

**Principe :** Une méthode `@Transactional` `claimReadyEvents()` effectue dans la même transaction :
1. Sélection des événements éligibles (`PENDING` ou `RETRY` dont `next_retry_at <= now`)
2. Mise à jour atomique vers `PROCESSING` avec `claimed_by` (UUID de l'instance) et `claimed_at`
3. `FOR UPDATE SKIP LOCKED` pour éviter que deux instances claiment la même ligne

**Nouvelle requête repository :**
```java
@Transactional
@Modifying
@Query(value = """
    UPDATE outbox
    SET status = 'PROCESSING',
        claimed_by = :ownerId,
        claimed_at = CURRENT_TIMESTAMP,
        updated_at = CURRENT_TIMESTAMP
    WHERE id IN (
        SELECT id FROM (
            SELECT id FROM outbox
            WHERE (status = 'PENDING')
               OR (status = 'RETRY' AND next_retry_at <= CURRENT_TIMESTAMP)
            ORDER BY created_at ASC
            LIMIT :batchSize
        ) sub
    )
    RETURNING id, type, payload, topic, event_uuid,
              retry_count, last_error, created_at
    "", nativeQuery = true)
List<Outbox> claimReadyEvents(@Param("ownerId") String ownerId,
                               @Param("batchSize") int batchSize);
```

**Reprise des orphelins :** Un scheduler dédié `reclaimOrphanedEvents()` (toutes les 30s) repasse les événements `PROCESSING` dont `claimed_at < now - 120s` vers `RETRY` avec backoff. Cela couvre le cas où une instance crash pendant la publication Kafka.

```java
@Transactional
@Modifying
@Query(value = """
    UPDATE outbox
    SET status = 'RETRY',
        retry_count = COALESCE(retry_count, 0) + 1,
        next_retry_at = CURRENT_TIMESTAMP + INTERVAL '30 seconds',
        last_error = 'Claim expiré — instance crashée',
        claimed_by = NULL,
        claimed_at = NULL,
        updated_at = CURRENT_TIMESTAMP
    WHERE status = 'PROCESSING'
      AND claimed_at < CURRENT_TIMESTAMP - INTERVAL '120 seconds'
    "", nativeQuery = true)
int reclaimOrphanedEvents();
```

**Pourquoi pas Redis seul :**
- Redis et PostgreSQL sont deux systèmes indépendants — le verrou Redis ne protège pas la mise à jour SQL
- `DEL` non atomique peut supprimer le verrou d'une autre instance (si TTL expire)
- Le statut `PROCESSING` rend l'état du traitement **visible en base** sans dépendre de Redis
- `SKIP LOCKED` est utile ici car la transaction englobe **sélection + mise à jour** (contrairement au plan précédent où la sélection était hors transaction)

### Correction 3 : Gestion des exceptions synchrones

**Problème identifié :** Si `kafkaTemplate.send()` lève une exception synchrone (ex: Kafka refuse la connexion), le verrou est libéré mais le statut Outbox n'est pas mis à jour. L'événement reste `PROCESSING` sans backoff.

**Solution :** Les exceptions synchrones passent par la même logique de retry que le callback asynchrone :

```java
try {
    kafkaTemplate.send(...).whenComplete((result, throwable) -> {
        processCallback(outbox, throwable);
    });
} catch (Exception e) {
    // Exception synchrone → retry avec backoff
    processFailure(outbox, e.getMessage());
}
```

### Correction 4 : Migration des anciens événements FAILED

**Problème identifié :** Les événements existants en statut `FAILED` ne seront jamais sélectionnés par la nouvelle requête qui ne cible que `PENDING` et `RETRY`.

**Solution :** La migration Flyway `V3_4__ADD_RETRY_COLUMNS.sql` convertit les lignes `FAILED` en `RETRY` avec `retry_count = 0` et `next_retry_at = CURRENT_TIMESTAMP`.

```sql
UPDATE outbox
SET status = 'RETRY',
    retry_count = 0,
    next_retry_at = CURRENT_TIMESTAMP,
    updated_at = CURRENT_TIMESTAMP
WHERE status = 'FAILED';
```

### Correction 5 : Limitation de `last_error`

**Règle :** Tronquer le message d'erreur à 1000 caractères et éviter de stocker des données sensibles (stack traces complètes, tokens, etc.). Seule la première ligne de l'erreur est conservée.

```java
String safeError = throwable.getMessage() != null
        ? throwable.getMessage().length() > 1000
            ? throwable.getMessage().substring(0, 1000)
            : throwable.getMessage()
        : "Erreur inconnue";
```

# Delivery Steps

### Step 1: Migration DB — colonnes de retry et de claim
Créer la migration Flyway `V3_4__ADD_OUTBOX_RETRY_AND_CLAIM.sql` qui ajoute toutes les colonnes nécessaires au retry et au claim PostgreSQL.

- Ajouter `retry_count INT NOT NULL DEFAULT 0`
- Ajouter `next_retry_at TIMESTAMP` (nullable)
- Ajouter `last_error TEXT` (nullable)
- Ajouter `claimed_by VARCHAR(36)` (nullable, UUID de l'instance)
- Ajouter `claimed_at TIMESTAMP` (nullable)
- Ajouter `updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP`
- Créer l'index partiel `idx_outbox_next_retry_at ON outbox(next_retry_at) WHERE status = 'RETRY'`
- Créer l'index partiel `idx_outbox_claimed_at ON outbox(claimed_at) WHERE status = 'PROCESSING'`
- **Migrer les lignes `FAILED` vers `RETRY`** avec `retry_count = 0` et `next_retry_at = CURRENT_TIMESTAMP`
- Initialiser les lignes existantes : `updated_at = COALESCE(updated_at, created_at)`

### Step 2: Entité Outbox — nouveaux champs
Modifier `Outbox.java` (47 lignes actuelles) pour ajouter les 6 champs de retry et de claim.

- Ajouter `retryCount` (Integer, `@Builder.Default` à 0)
- Ajouter `nextRetryAt` (LocalDateTime, nullable)
- Ajouter `lastError` (String, nullable)
- Ajouter `claimedBy` (String, nullable)
- Ajouter `claimedAt` (LocalDateTime, nullable)
- Ajouter `updatedAt` (LocalDateTime, nullable)
- Conserver les 6 champs existants sans modification
- Conserver les annotations Lombok existantes

### Step 3: Repository — claim atomique et reprise des orphelins
Modifier `OutboxRepo.java` (12 lignes actuelles) pour ajouter les méthodes de claim et de reprise.

- Créer `claimReadyEvents(String ownerId, int batchSize)` avec `@Transactional`, `@Modifying`, requête native `UPDATE ... WHERE id IN (SELECT ... FOR UPDATE SKIP LOCKED) RETURNING ...`
- Créer `reclaimOrphanedEvents()` avec `@Transactional`, `@Modifying`, requête native qui repasse `PROCESSING` expirés vers `RETRY`
- Conserver `findAllByStatus()` pour la rétrocompatibilité

### Step 4: EmailService — retry, Dead Letter, et claim PostgreSQL
Modifier `EmailService.java` (106 lignes actuelles) pour implémenter l'ensemble du mécanisme.

- Ajouter les constantes : `PROCESSING = "PROCESSING"`, `RETRY = "RETRY"`, `DEAD_LETTER = "DEAD_LETTER"`, `MAX_RETRIES = 5`, `INITIAL_BACKOFF_SECONDS = 30`, `MAX_BACKOFF_SECONDS = 600`, `CLAIM_EXPIRY_SECONDS = 120`
- Générer un `INSTANCE_OWNER_ID` (UUID) au démarrage du service pour identifier l'instance
- Remplacer `findAllByStatus(PENDING)` par `claimReadyEvents(instanceOwnerId, BATCH_SIZE)` dans `sendEmail()`
- Le claim est transactionnel — la sélection et la mise à jour `PROCESSING` sont atomiques
- Dans le callback `whenComplete()` en cas d'échec :
  - Incrémenter `retryCount`
  - Si `newRetryCount > MAX_RETRIES` (6ème échec) : passer à `DEAD_LETTER`
  - Sinon : passer à `RETRY` avec backoff exponentiel plafonné à `MAX_BACKOFF_SECONDS`
- **Gérer les exceptions synchrones** via `processFailure()` avec la même logique de retry
- Ajouter un scheduler `@Scheduled(fixedDelay = 30000)` `reclaimOrphanedEvents()` qui repasse les `PROCESSING` expirés vers `RETRY`
- Modifier `updateOutboxStatus()` pour accepter les paramètres `lastError`, `retryCount`, `nextRetryAt` et mettre à jour `updatedAt`
- Supprimer le statut `FAILED` (remplacé par `RETRY` → `DEAD_LETTER`)
- **Pas d'injection de `RedisTemplate`** — Redis n'est plus utilisé pour la coordination