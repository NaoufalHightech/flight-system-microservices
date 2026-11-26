# Architecture Kafka — Améliorations et Impact

## 1. Schéma d'architecture global

```mermaid
flowchart TB
    subgraph Client["🖥️ Client (API REST)"]
        C[Création de réservation]
    end

    subgraph BookingService["📦 Flight Booking Service (Spring Boot)"]
        subgraph API["Couche API"]
            CTRL[BookingController]
        end

        subgraph Business["Couche Business"]
            BSV[FlightBookingServiceImpl]
            TT[TransactionTemplate]
        end

        subgraph OutboxPattern["Pattern Outbox"]
            OUTBOX[(Table OUTBOX<br/>PostgreSQL)]
            ESRV["EmailService<br/>@Scheduled"]
            KAFKA_TPL[KafkaTemplate]
        end

        subgraph ProducerConfig["Configuration Producer"]
            PF[ProducerFactory<br/>acks=all, retries=3]
        end

        C --> CTRL
        CTRL --> BSV
        BSV --> TT
        TT -->|"1. SAVE Booking + 2. SAVE Outbox<br/>(eventUuid généré atomiquement)"| OUTBOX
        OUTBOX -->|"2. Poll PENDING<br/>toutes les 10s"| ESRV
        ESRV -->|"3. buildEmailEvent()"| KAFKA_TPL
        KAFKA_TPL -->|"4. send() avec<br/>whenComplete callback"| PF
        PF -->|"5. Message publié"| Kafka
    end

    subgraph KafkaBroker["📨 Apache Kafka Broker"]
        Kafka[Kafka Broker<br/>Topic: flight.email.topic<br/>Partitions: 2]
    end

    subgraph NotificationService["📧 Flight Notification Service (Spring Boot)"]
        subgraph Consumer["Kafka Consumer"]
            EL["EmailNotificationListener<br/>@KafkaListener"]
            ACK["Acknowledgment<br/>manuel (manual_immediate)"]
        end

        subgraph Idempotence["Idempotence Persistante"]
            ISRV[IdempotenceService]
            REDIS[(Redis<br/>SETNX + TTL 7j)]
        end

        subgraph Processing["Traitement"]
            OBJ[ObjectMapper<br/>Jackson]
            EMAIL["Email Processing<br/>(TODO: SendGrid/AWS SES)"]
        end

        Kafka -->|"6. Consommation<br/>group-id: email-group"| EL
        EL -->|"7. Désérialisation JSON"| OBJ
        OBJ -->|"8. Vérification idempotence"| ISRV
        ISRV -->|"9. SETNX atomique"| REDIS
        REDIS -->|"Duplicata?"| ISRV
        ISRV -->|"Nouveau"| EMAIL
        ISRV -->|"Duplicata → skip"| ACK
        EMAIL -->|"10. Ack manuel"| ACK
        ACK -->|"Confirmation"| Kafka
    end

    subgraph Infra["🏗️ Infrastructure"]
        PG[(PostgreSQL<br/>Booking DB)]
        ZK[ZooKeeper]
    end

    OUTBOX -.-> PG
    Kafka -.-> ZK

    style Client fill:#e1f5fe
    style BookingService fill:#fff3e0
    style KafkaBroker fill:#f3e5f5
    style NotificationService fill:#e8f5e9
    style Infra fill:#fce4ec
    style REDIS fill:#ffebee,stroke:#f44336,stroke-width:2px
    style OUTBOX fill:#fff9c4,stroke:#fbc02d,stroke-width:2pxflowchart TB
    subgraph Client["🖥️ Client (API REST)"]
        C[Création de réservation]
    end

    subgraph BookingService["📦 Flight Booking Service (Spring Boot)"]
        subgraph API["Couche API"]
            CTRL[BookingController]
        end

        subgraph Business["Couche Business"]
            BSV[FlightBookingServiceImpl]
            TT[TransactionTemplate]
        end

        subgraph OutboxPattern["Pattern Outbox"]
            OUTBOX[(Table OUTBOX<br/>PostgreSQL)]
            ESRV["EmailService<br/>@Scheduled"]
            KAFKA_TPL[KafkaTemplate]
        end

        subgraph ProducerConfig["Configuration Producer"]
            PF[ProducerFactory<br/>acks=all, retries=3]
        end

        C --> CTRL
        CTRL --> BSV
        BSV --> TT
        TT -->|"1. SAVE Booking + 2. SAVE Outbox<br/>(eventUuid généré atomiquement)"| OUTBOX
        OUTBOX -->|"2. Poll PENDING<br/>toutes les 10s"| ESRV
        ESRV -->|"3. buildEmailEvent()"| KAFKA_TPL
        KAFKA_TPL -->|"4. send() avec<br/>whenComplete callback"| PF
        PF -->|"5. Message publié"| Kafka
    end

    subgraph KafkaBroker["📨 Apache Kafka Broker"]
        Kafka[Kafka Broker<br/>Topic: flight.email.topic<br/>Partitions: 2]
    end

    subgraph NotificationService["📧 Flight Notification Service (Spring Boot)"]
        subgraph Consumer["Kafka Consumer"]
            EL["EmailNotificationListener<br/>@KafkaListener"]
            ACK["Acknowledgment<br/>manuel (manual_immediate)"]
        end

        subgraph Idempotence["Idempotence Persistante"]
            ISRV[IdempotenceService]
            REDIS[(Redis<br/>SETNX + TTL 7j)]
        end

        subgraph Processing["Traitement"]
            OBJ[ObjectMapper<br/>Jackson]
            EMAIL["Email Processing<br/>(TODO: SendGrid/AWS SES)"]
        end

        Kafka -->|"6. Consommation<br/>group-id: email-group"| EL
        EL -->|"7. Désérialisation JSON"| OBJ
        OBJ -->|"8. Vérification idempotence"| ISRV
        ISRV -->|"9. SETNX atomique"| REDIS
        REDIS -->|"Duplicata?"| ISRV
        ISRV -->|"Nouveau"| EMAIL
        ISRV -->|"Duplicata → skip"| ACK
        EMAIL -->|"10. Ack manuel"| ACK
        ACK -->|"Confirmation"| Kafka
    end

    subgraph Infra["🏗️ Infrastructure"]
        PG[(PostgreSQL<br/>Booking DB)]
        ZK[ZooKeeper]
    end

    OUTBOX -.-> PG
    Kafka -.-> ZK

    style Client fill:#e1f5fe
    style BookingService fill:#fff3e0
    style KafkaBroker fill:#f3e5f5
    style NotificationService fill:#e8f5e9
    style Infra fill:#fce4ec
    style REDIS fill:#ffebee,stroke:#f44336,stroke-width:2px
    style OUTBOX fill:#fff9c4,stroke:#fbc02d,stroke-width:2px
```

---

## 2. Schéma de flux de données — Réservation à notification

```mermaid
sequenceDiagram
  participant C as Client
  participant BC as BookingController
  participant BSV as FlightBookingServiceImpl
  participant DB as PostgreSQL (Booking + Outbox)
  participant ES as EmailService (@Scheduled)
  participant KT as KafkaTemplate
  participant K as Kafka Broker
  participant EL as EmailNotificationListener
  participant IS as IdempotenceService
  participant R as Redis

  C->>BC: POST /api/flights/book
  BC->>BSV: createBooking(bookingDto)

  Note over BSV, DB: ⚡ Transaction atomique
  rect rgb(255, 249, 196)
    BSV->>BSV: Générer eventUuid = UUID.randomUUID()
    BSV->>DB: SAVE Booking entity
    BSV->>DB: SAVE Outbox(eventUuid, PENDING)
    DB-->>BSV: Commit transaction
  end

  BSV-->>BC: Retourne BookingDto
  BC-->>C: 200 OK + BookingDto

  Note over ES, K: 🔄 Polling toutes les 10 secondes
  loop @Scheduled(fixedDelay=10s)
    ES->>DB: SELECT * FROM outbox WHERE status='PENDING' LIMIT 10
    DB-->>ES: Liste d'Outbox PENDING
    ES->>KT: buildEmailEvent(payload, eventUuid)
    KT->>K: send(topic, eventUuid, json)
    K-->>KT: SendResult (partition, offset)
    ES->>DB: UPDATE outbox SET status='SENT'
  end

  Note over EL, R: 📥 Consommation Kafka
  K->>EL: ConsumerRecord<String, String>
  EL->>EL: objectMapper.readValue() → EmailEvent
  EL->>IS: isDuplicate(eventUuid)
  IS->>R: SETNX idempotence:email:event:{uuid} "1"

  alt Duplicata détecté (SETNX = false)
    R-->>IS: false (déjà existant)
    IS-->>EL: true (duplicata)
    EL->>K: ack.acknowledge() (skip)
  else Nouvel événement (SETNX = true)
    R-->>IS: true (nouveau)
    R->>R: EXPIRE key 604800s (7 jours)
    IS-->>EL: false (nouveau)
    EL->>EL: processEmailEvent(emailEvent)
    EL->>K: ack.acknowledge()
  end
```

---

## 3. Schéma d'idempotence Redis

```mermaid
flowchart LR
  subgraph Redis["🔴 Redis — Idempotence Store"]
    K1["idempotence:email:event:abc-123<br/>TTL: 604800s"]
    K2["idempotence:email:event:def-456<br/>TTL: 604700s"]
    K3["idempotence:email:event:ghi-789<br/>TTL: 604600s"]
  end

  subgraph Consumer1["📧 Notification Service<br/>Instance 1"]
    C1[IdempotenceService<br/>isDuplicate(uuid)]
  end

  subgraph Consumer2["📧 Notification Service<br/>Instance 2"]
    C2[IdempotenceService<br/>isDuplicate(uuid)]
  end

  C1 -->|"SETNX atomique"| Redis
  C2 -->|"SETNX atomique"| Redis

  style Redis fill:#ffebee,stroke:#f44336,stroke-width:3px
  style Consumer1 fill:#e8f5e9
  style Consumer2 fill:#e8f5e9
```

---

## 4. Détail de chaque amélioration et son impact

### 4.1. Event UUID stable

**Quoi :** Chaque événement reçoit un `eventUuid` (UUID v4) généré dans la transaction de réservation.

**Où :**
- `FlightBookingServiceImpl.java` — `bookAndNotify()` génère `UUID.randomUUID()` dans `transactionTemplate.execute()`.
- `Outbox.java` — champ `eventUuid` avec `@Column(unique = true, nullable = false)`.
- `V3_3__ADD_EVENT_UUID.sql` — migration Flyway ajoutant la colonne et l'index unique.

**Pourquoi :**
- Avant : aucun identifiant stable → impossible de détecter les doublons côté consumer.
- Après : l'`eventUuid` est la clé d'idempotence qui traverse tout le pipeline (Outbox → Kafka → Consumer → Redis).

**Impact :**
| Avant | Après |
|-------|-------|
| Pas d'identifiant stable | UUID v4 unique par événement |
| Impossible de détecter les doublons | Idempotence garantie via Redis SETNX |
| Risque de notifications en double | Zéro notification en double |

---

### 4.2. Réservation atomique (Outbox dans la transaction)

**Quoi :** La création de la réservation et la persistance de l'Outbox se font dans la même transaction JPA.

**Où :** `FlightBookingServiceImpl.java` — méthode `bookAndNotify()` utilise `transactionTemplate.execute()`.

**Pourquoi :**
- Avant : si l'application crash après la réservation mais avant l'Outbox, l'événement est perdu.
- Après : `booking` et `outbox` sont persistés ensemble. Soit les deux sont écrits, soit aucun (rollback).

**Impact :**
| Avant | Après |
|-------|-------|
| Événement potentiellement perdu | Zéro perte d'événement |
| Incohérence Booking ↔ Notification | Cohérence garantie par la transaction |
| Pas de garantie de livraison | Garantie "at-least-once" via Outbox |

---

### 4.3. Pattern Outbox avec polling

**Quoi :** Les événements sont d'abord écrits dans la table `outbox` (PostgreSQL), puis un `@Scheduled` poll les entrées `PENDING` et les publie sur Kafka.

**Où :**
- `EmailService.java` — `@Scheduled(fixedDelay = 10000)` poll les PENDING et les envoie.
- `Outbox.java` — entité JPA avec statut (PENDING, SENT, FAILED).
- `OutboxRepo.java` — repository avec `findAllByStatus()`.

**Pourquoi :**
- Avant : envoi Kafka direct dans le flux de réservation → si Kafka est down, la réservation échoue.
- Après : l'Outbox découple la réservation de la notification. La réservation réussit même si Kafka est indisponible.

**Impact :**
| Avant | Après |
|-------|-------|
| Réservation bloquée si Kafka down | Réservation indépendante de Kafka |
| Pas de retry | Retry automatique via polling |
| Pas de traçabilité | Statut PENDING/SENT/FAILED visible |

---

### 4.4. Publisher fiabilisé (Kafka Producer Config)

**Quoi :** Configuration du producer Kafka avec `acks=all`, `retries=3`, `batch.size=16384`, `linger.ms=10`, `buffer.memory=33554432`.

**Où :** `KafkaProducerConfig.java` — `ProducerFactory` avec propriétés optimisées.

**Pourquoi :**
- `acks=all` : tous les replicas confirment → zéro perte de message.
- `retries=3` : 3 tentatives automatiques en cas d'échec transitoire.
- `batch.size` + `linger.ms` : regroupement des messages pour de meilleures performances.

**Impact :**
| Avant | Après |
|-------|-------|
| Configuration par défaut (acks=1) | acks=all (durabilité maximale) |
| Pas de retries | 3 retries automatiques |
| Messages envoyés un par un | Batch de 16Ko avec linger 10ms |

---

### 4.5. Gestion des erreurs Producer (whenComplete callback)

**Quoi :** Chaque `kafkaTemplate.send()` retourne un `CompletableFuture` avec `whenComplete()` pour gérer succès et échec.

**Où :** `EmailService.java` — callback sur chaque envoi Kafka.

**Pourquoi :**
- Avant : le résultat de `send()` était ignoré → pas de visibilité sur les échecs.
- Après : succès → statut `SENT` dans Outbox. Échec → statut `FAILED` dans Outbox.

**Impact :**
| Avant | Après |
|-------|-------|
| Résultat ignoré | Callback asynchrone sur chaque envoi |
| Pas de traçabilité du statut | Statut SENT/FAILED dans Outbox |
| Messages perdus silencieusement | Erreurs loggées et tracées |

---

### 4.6. Consumer Kafka dédié avec ack manuel

**Quoi :** `@KafkaListener` dans une classe `@Component` dédiée (`EmailNotificationListener`) avec `ConsumerRecord` + `Acknowledgment` manuel.

**Où :**
- `EmailNotificationListener.java` — écoute le topic avec `manual_immediate`.
- `application.yml` (Notification) — `enable-auto-commit: false`, `ack-mode: manual_immediate`.

**Pourquoi :**
- Avant : `@KafkaListener` dans la classe principale → pas de contrôle sur l'ack.
- Après : ack manuel → le message n'est confirmé que après traitement réussi.

**Impact :**
| Avant | Après |
|-------|-------|
| Auto-commit → perte si crash après ack | Ack manuel → confirmation après traitement |
| Listener dans la classe main | Listener dédié, séparé des concerns |
| Pas de gestion d'erreurs | Catch JsonProcessingException + Exception générale |

---

### 4.7. Idempotence persistante via Redis ⭐

**Quoi :** Les `eventUuid` déjà traités sont stockés dans Redis avec `SETNX` (atomique) et un TTL de 7 jours.

**Où :**
- `IdempotenceService.java` — `isDuplicate()` utilise `redisTemplate.opsForValue().setIfAbsent()`.
- `EmailNotificationListener.java` — appelle `idempotenceService.isDuplicate()` au lieu de `ConcurrentHashMap`.
- `application.yml` (Notification) — configuration Redis (host, port, TTL).
- `docker-compose.yml` — service Redis `bitnamilegacy/redis:latest` sur le port 6379.

**Pourquoi ConcurrentHashMap était insuffisant :**
| Problème | ConcurrentHashMap | Redis |
|----------|-------------------|-------|
| Redémarrage du service | ❌ Données perdues | ✅ Persistées |
| Multi-instance du service | ❌ Chaque instance a son propre Set | ✅ Partagé entre toutes les instances |
| Scalabilité horizontale | ❌ Impossible de coordonner | ✅ Coordination naturelle |
| Expiration automatique | ❌ Mémoire accumulée indéfiniment | ✅ TTL de 7 jours, auto-suppression |

**Fonctionnement de SETNX :**
```
1. Consumer reçoit eventUuid = "abc-123"
2. IdempotenceService.isDuplicate("abc-123")
3. Redis SETNX "idempotence:email:event:abc-123" "1"
   → Retourne TRUE : nouveau, on traite
   → Retourne FALSE : duplicata, on skip
4. Si nouveau : EXPIRE key 604800 (7 jours)
```

**Impact :**
| Avant | Après |
|-------|-------|
| Idempotence en mémoire (volatile) | Idempotence persistante (Redis) |
| Perd les doublons après redémarrage | Survit aux redémarrages |
| Ne fonctionne pas en multi-instance | Fonctionne en multi-instance |
| Mémoire accumulée sans limite | TTL auto-supprime après 7 jours |
| Risque de notifications en double après crash | Zéro doublon, même après crash |

---

### 4.8. Jackson au lieu de Gson

**Quoi :** Remplacement de Gson par Jackson (`ObjectMapper`) pour la sérialisation/désérialisation JSON.

**Où :**
- `EmailBuilders.java` (Booking) — `ObjectMapper.writeValueAsString()`.
- `EmailNotificationListener.java` (Notification) — `ObjectMapper.readValue()`.

**Pourquoi :**
- Jackson est le JSON par défaut de Spring Boot → moins de dépendances, meilleure intégration.
- Gson ajoutait une dépendance externe inutile.

**Impact :**
| Avant | Après |
|-------|-------|
| Gson + Jackson (double dépendance) | Jackson seul |
| Sérialisation manuelle Gson | ObjectMapper natif Spring |
| Risque de version conflictuelle | Version gérée par Spring Boot BOM |

---

## 5. Infrastructure requise

```mermaid
flowchart TB
  subgraph Docker["🐳 Docker Compose"]
    PG[PostgreSQL<br/>Port 5432]
    ZK[ZooKeeper<br/>Port 2181]
    K[Kafka<br/>Port 9092]
    KU[Kafka UI<br/>Port 8080]
    R[Redis<br/>Port 6379]
    J[Jaeger<br/>Port 16686]
    P[Prometheus<br/>Port 9090]
  end

  subgraph Services["🔧 Microservices"]
    BS[Booking Service<br/>Port 8086]
    NS[Notification Service<br/>Port 8883]
  end

  BS --> PG
  BS --> K
  NS --> K
  NS --> R

  K --> ZK

  style Docker fill:#e3f2fd
  style Services fill:#fff3e0
  style R fill:#ffebee,stroke:#f44336,stroke-width:2px
```

---

## 6. Résumé des garanties

| Garantie | Mécanisme | Niveau |
|----------|-----------|--------|
| **Zéro perte d'événement** | Outbox dans la transaction + polling | ✅ Fort |
| **Zéro doublon de notification** | eventUuid + Redis SETNX + TTL | ✅ Fort |
| **Durabilité des messages Kafka** | acks=all + retries=3 | ✅ Fort |
| **Contrôle de confirmation** | Ack manuel (manual_immediate) | ✅ Fort |
| **Traçabilité du statut** | PENDING → SENT/FAILED dans Outbox | ✅ Fort |
| **Scalabilité horizontale** | Redis partagé entre instances | ✅ Fort |
| **Survie aux redémarrages** | Outbox (PostgreSQL) + Idempotence (Redis) | ✅ Fort |
| **Expiration automatique** | TTL 7 jours sur les clés Redis | ✅ Fort |

---

## 7. Points d'attention et évolutions futures

1. **Dead-letter queue** : Les messages FAILED pourraient être routés vers un topic de dead-letter pour investigation manuelle.
2. **Monitoring Redis** : Ajouter les métriques Redis (hit rate, memory usage) dans Prometheus.
3. **Service d'email réel** : Remplacer le TODO par SendGrid, AWS SES, ou un autre provider.
4. **Schema Registry** : Ajouter Avro/Protobuf pour le versioning des schémas de messages.
5. **Outbox CDC** : Remplacer le polling par Change Data Capture (Debezium) pour une publication en temps réel.
