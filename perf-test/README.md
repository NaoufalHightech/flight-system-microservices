# Test de Charge — Flight System

## 📋 Vue d'ensemble

Ce dossier contient les outils de test de charge pour valider la résilience de l'application Flight System sous charge élevée, notamment avec le cluster Kafka 3 brokers en mode KRaft.

## 🏗️ Architecture du cluster Kafka

```
┌─────────────────────────────────────────────────────────────┐
│                    Cluster Kafka KRaft                       │
│                                                             │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐      │
│  │  kafka-1     │  │  kafka-2     │  │  kafka-3     │      │
│  │ :9092 (ext)  │  │ :9094 (ext)  │  │ :9095 (ext)  │      │
│  │ :19092 (int) │  │ :19092 (int) │  │ :19092 (int) │      │
│  │ :9093 (ctrl) │  │ :9093 (ctrl) │  │ :9093 (ctrl) │      │
│  └──────┬───────┘  └──────┬───────┘  └──────┬───────┘      │
│         └─────────────────┬─────────────────┘               │
│                           │                                 │
│              Quorum Controller (KRaft)                       │
│              Replication Factor: 3                           │
│              Min In-Sync Replicas: 2                         │
│              acks=all (durabilité maximale)                  │
└─────────────────────────────────────────────────────────────┘
```

### Configuration KRaft

- **Mode** : KRaft (sans ZooKeeper) — chaque broker est aussi un controller
- **Quorum Voters** : `1@kafka-1:9093,2@kafka-2:9093,3@kafka-3:9093`
- **Cluster ID** : `4L6g3nShT-eMCtK--X86sw` (identique pour les 3 brokers)
- **Replication Factor** : 3 (chaque message est répliqué sur les 3 brokers)
- **Min ISR** : 2 (au moins 2 replicas doivent confirmer)
- **acks=all** : le leader attend la confirmation de tous les followers

### Ports exposés

| Broker | Port externe | Port interne | Port controller |
|--------|-------------|--------------|-----------------|
| kafka-1 | 9092 | 19092 | 9093 |
| kafka-2 | 9094 | 19092 | 9093 |
| kafka-3 | 9095 | 19092 | 9093 |

## 🚀 Prérequis

1. **Docker Desktop** installé et démarré
2. **JMeter 5.6+** installé :
   - Téléchargement : https://jmeter.apache.org/download_jmeter.cgi
   - Ou via Chocolatey : `choco install jmeter`
3. **Java 17+** (pour JMeter)

## 📝 Procédure d'exécution

### Étape 1 : Démarrer l'infrastructure

```powershell
# Depuis le dossier docker/
cd C:\Users\naouf\IdeaProjects\flight-system\docker

# Démarrer tous les services (PostgreSQL, Kafka 3 brokers, Redis, etc.)
docker-compose up -d

# Vérifier que les 3 brokers sont en ligne
docker-compose ps

# Attendre que Kafka soit prêt (quelques secondes)
# Vérifier via Kafka UI : http://localhost:8080
```

### Étape 2 : Démarrer les services Spring Boot

```powershell
# Démarrer chaque service (dans des terminaux séparés ou en background)

# Gateway (port 7777)
cd C:\Users\naouf\IdeaProjects\flight-system\flight-gateway-service
.\mvnw.cmd spring-boot:run

# Booking Service (port 8086)
cd C:\Users\naouf\IdeaProjects\flight-system\flight-booking-service
.\mvnw.cmd spring-boot:run

# Search Service (port 8082)
cd C:\Users\naouf\IdeaProjects\flight-system\flight-search-service
.\mvnw.cmd spring-boot:run

# Notification Service (port 8085)
cd C:\Users\naouf\IdeaProjects\flight-system\flight-notification-service
.\mvnw.cmd spring-boot:run
```

### Étape 3 : Vérifier la connectivité

```powershell
# Tester le gateway
curl http://localhost:7777/api/flights/search

# Tester la création d'une réservation
curl -X POST http://localhost:7777/api/flights/bookings `
  -H "Content-Type: application/json" `
  -d '{"userId": 1, "flightId": 1}'
```

### Étape 4 : Lancer le test de charge

```powershell
# Option 1 : Via le script PowerShell (recommandé)
cd C:\Users\naouf\IdeaProjects\flight-system\perf-test
.\run-load-test.ps1

# Option 2 : Via JMeter directement
jmeter -n -t flight-system-load-test.jmx -l results\all-results.csv -e -o report

# Option 3 : Via JMeter GUI (pour visualiser en temps réel)
jmeter -t flight-system-load-test.jmx
```

## 📊 Scénarios de test

### Scénario 1 : Réservations massives (Load Test)

| Paramètre | Valeur |
|-----------|--------|
| Threads | 200 utilisateurs virtuels |
| Rampe | 60 secondes (progressif) |
| Durée | 30 minutes |
| Endpoint | POST /api/flights/bookings |
| Délai entre requêtes | 100ms ± 50ms |
| **Charge estimée** | ~3-5 req/s par thread → ~600-1000 req/s au pic |

**Objectif** : Valider que le système tient une charge soutenue de réservations pendant 30 minutes sans dégradation.

### Scénario 2 : Lecture des réservations (Load Test)

| Paramètre | Valeur |
|-----------|--------|
| Threads | 100 utilisateurs virtuels |
| Rampe | 30 secondes |
| Durée | 30 minutes |
| Endpoint | GET /api/flights/bookings |
| Délai entre requêtes | 200ms ± 100ms |
| **Charge estimée** | ~3-5 req/s par thread → ~300-500 req/s au pic |

**Objectif** : Tester la lecture concurrente pendant que les réservations s'accumulent.

### Scénario 3 : Recherche de vols (Load Test)

| Paramètre | Valeur |
|-----------|--------|
| Threads | 150 utilisateurs virtuels |
| Rampe | 45 secondes |
| Durée | 30 minutes |
| Endpoint | GET /api/flights/search |
| Délai entre requêtes | 150ms ± 75ms |
| **Charge estimée** | ~4-7 req/s par thread → ~600-1000 req/s au pic |

**Objectif** : Tester la recherche de vols sous charge.

### Scénario 4 : Stress Test — Pic de charge

| Paramètre | Valeur |
|-----------|--------|
| Threads | **500 utilisateurs virtuels** |
| Rampe | **10 secondes** (pic brutal) |
| Durée | 5 minutes |
| Endpoint | POST /api/flights/bookings |
| Délai entre requêtes | **0ms** (pas de délai) |
| **Charge estimée** | ~50 req/s par thread → **~25 000 req/s au pic** |

**Objectif** : Pousser le système au-delà de ses limites pour observer :
- Le point de rupture (throughput max)
- Le comportement du rate limiter (Redis : 100 req/s burst 200)
- La file d'attente Kafka sous charge
- La gestion des erreurs et timeouts
- La consommation CPU/mémoire

## 📈 Analyse des résultats

### Fichiers de sortie

| Fichier | Description |
|---------|-------------|
| `results/all-results.csv` | Toutes les requêtes avec détails (temps, statut, erreur) |
| `results/booking-load-test.csv` | Résultats du scénario 1 |
| `results/get-load-test.csv` | Résultats du scénario 2 |
| `results/search-load-test.csv` | Résultats du scénario 3 |
| `results/stress-load-test.csv` | Résultats du scénario 4 |
| `report/index.html` | Rapport HTML complet avec graphiques |

### Métriques clés à surveiller

1. **Throughput** (req/s) : Nombre de requêtes traitées par seconde
2. **Temps de réponse moyen** : Latence moyenne en ms
3. **90th/95th/99th percentile** : Latence aux percentiles élevés
4. **Taux d'erreur** : Pourcentage de requêtes échouées
5. **Code HTTP** : Distribution des codes (200, 201, 429, 500, 503)

### Seuils d'alerte

| Métrique | Seuil acceptable | Seuil critique |
|----------|-----------------|----------------|
| Temps de réponse moyen | < 500ms | > 2000ms |
| 95th percentile | < 1000ms | > 5000ms |
| Taux d'erreur | < 1% | > 5% |
| Throughput POST | > 100 req/s | < 50 req/s |

### Points d'observation Kafka

Sous charge, surveiller via Kafka UI (http://localhost:8080) :

- **Lag des consumers** : Si le lag augmente, le consumer ne suit pas le producer
- **Répartition des partitions** : Vérifier que les 3 brokers sont utilisés
- **Taille des messages** : Volume de données transitant par seconde
- **Réélections de leaders** : Signe de problème si fréquentes

### Points d'observation Redis

- **Idempotence** : Vérifier que les doublons sont correctement détectés
- **Rate limiter** : Le gateway limite à 100 req/s (burst 200)
- **TTL des clés** : Les eventUuid expirent après 7 jours

## 🔧 Ajustement des paramètres

### Modifier la charge

Dans `flight-system-load-test.jmx`, ajustez :

```xml
<!-- Nombre de threads -->
<stringProp name="ThreadGroup.num_threads">200</stringProp>

<!-- Temps de rampe (secondes) -->
<stringProp name="ThreadGroup.ramp_time">60</stringProp>

<!-- Durée du test (secondes) -->
<stringProp name="ThreadGroup.duration">1800</stringProp>
```

### Modifier le rate limiter

Dans `flight-gateway-service/src/main/resources/application.yml` :

```yaml
spring:
  cloud:
    gateway:
      default-filters:
        - name: RequestRateLimiter
          args:
            redis-rate-limiter.replenishRate: 100  # req/s soutenue
            redis-rate-limiter.burstCapacity: 200   # burst max
```

### Modifier la configuration Kafka

Dans `docker/docker-compose.yml`, chaque broker :

```yaml
KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 3
KAFKA_DEFAULT_REPLICATION_FACTOR: 3
KAFKA_MIN_INSYNC_REPLICAS: 2
```

## 🧹 Nettoyage

```powershell
# Arrêter tous les conteneurs
cd C:\Users\naouf\IdeaProjects\flight-system\docker
docker-compose down

# Supprimer les volumes Kafka (attention : perte de données)
docker-compose down -v

# Supprimer les résultats du test
Remove-Item -Recurse -Force C:\Users\naouf\IdeaProjects\flight-system\perf-test\results
Remove-Item -Recurse -Force C:\Users\naouf\IdeaProjects\flight-system\perf-test\report
```

## 📁 Structure des fichiers

```
perf-test/
├── flight-system-load-test.jmx    # Plan de test JMeter
├── run-load-test.ps1              # Script de lancement PowerShell
├── README.md                      # Ce fichier
├── results/                       # Résultats CSV (généré)
│   ├── all-results.csv
│   ├── booking-load-test.csv
│   ├── get-load-test.csv
│   ├── search-load-test.csv
│   └── stress-load-test.csv
└── report/                        # Rapport HTML (généré)
    └── index.html
```

## 💡 Conseils

1. **Commencez petit** : Réduisez les threads à 10-50 pour valider le setup avant le test complet
2. **Surveillez les logs** : Ouvrez les logs des services pendant le test pour détecter les erreurs
3. **Monitor les ressources** : Utilisez `docker stats` pour surveiller CPU/mémoire des conteneurs
4. **Testez progressivement** : Augmentez la charge par paliers (50 → 100 → 200 → 500 threads)
5. **Vérifiez Kafka UI** : http://localhost:8080 pour voir le lag et la répartition en temps réel
6. **Prometheus** : http://localhost:9090 pour les métriques Spring Boot
