package com.email.service;

// Template Redis pour les opérations de lecture/écriture sur Redis
import org.springframework.data.redis.core.RedisTemplate;
// Logger SLF4J
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
// Annotation Spring pour marquer un service
import org.springframework.stereotype.Service;
// Injection de propriétés Spring via annotation
import org.springframework.beans.factory.annotation.Value;
// Injection de dépendances Spring via constructeur
import org.springframework.beans.factory.annotation.Autowired;

import java.time.Duration;

/**
 * Service d'idempotence persistante utilisant Redis
 * Stocke les eventUuid déjà traités avec un TTL pour éviter le traitement en double
 * entre les redémarrages du service et les consommateurs multiples
 */
@Service
public class IdempotenceService {

    // Logger pour tracer les opérations d'idempotence
    private static final Logger log = LoggerFactory.getLogger(IdempotenceService.class);

    // RedisTemplate typé pour les opérations sur les clés/valeurs String
    private final RedisTemplate<String, String> redisTemplate;

    // Préfixe des clés Redis pour isoler les eventUuid du consumer
    private static final String KEY_PREFIX = "idempotence:email:event:";

    private final long ttlSeconds;

    /**
     * Constructeur injectant RedisTemplate automatiquement par Spring
     * @param redisTemplate template Redis configuré par Spring Boot auto-configuration
     */
    @Autowired
    public IdempotenceService(RedisTemplate<String, String> redisTemplate,
                              @Value("${app.idempotence.ttl-seconds:604800}") long ttlSeconds) {
        this.redisTemplate = redisTemplate;
        this.ttlSeconds = ttlSeconds;
    }

    /**
     * Vérifie si l'événement a déjà été traité et le marque comme traité si ce n'est pas le cas
     * Utilise SETNX (SET if Not eXists) atomique de Redis pour la sécurité thread
     * @param eventUuid identifiant unique stable de l'événement
     * @return true si l'événement a déjà été traité (duplicata), false sinon
     */
    public boolean isDuplicate(String eventUuid) {
        // Construit la clé Redis unique pour cet eventUuid
        String key = KEY_PREFIX + eventUuid;

        // Tente d'ajouter la clé avec SETNX (atomique) ; retourne true si la clé n'existait pas
        // Si la clé existait déjà, retourne false (duplicata détecté)
        Boolean isNew = redisTemplate.opsForValue().setIfAbsent(key, "1", Duration.ofSeconds(ttlSeconds));

        if (isNew == null) {
            throw new IllegalStateException("Redis n’a pas confirmé le claim de l’événement");
        }

        // Si isNew est false, l'événement a déjà été traité
        if (!isNew) {
            log.debug("Événement duplicata détecté en Redis - eventUuid: {}", eventUuid);
            return true;
        }

        log.debug("Nouvel eventUuid enregistré en Redis avec TTL={}s - eventUuid: {}", ttlSeconds, eventUuid);
        return false;
    }

    public void release(String eventUuid) {
        redisTemplate.delete(KEY_PREFIX + eventUuid);
    }

    /**
     * Vérifie si un eventUuid existe déjà dans Redis sans le marquer comme traité
     * Utile pour les vérifications de diagnostic
     * @param eventUuid identifiant unique de l'événement
     * @return true si l'événement existe déjà, false sinon
     */
    public boolean exists(String eventUuid) {
        // Vérifie l'existence de la clé sans la modifier
        String key = KEY_PREFIX + eventUuid;
        return Boolean.TRUE.equals(redisTemplate.hasKey(key));
    }
}
