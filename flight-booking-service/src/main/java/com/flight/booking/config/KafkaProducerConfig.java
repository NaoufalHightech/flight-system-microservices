package com.flight.booking.config;

// Template Kafka pour envoyer des messages
import org.springframework.kafka.core.KafkaTemplate;
// Configuration des propriétés du producer Kafka
import org.springframework.kafka.core.ProducerFactory;
// Logging SLF4J
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
// Annotations Spring pour la configuration
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.beans.factory.annotation.Value;
// Classes Kafka pour les propriétés de configuration
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
// Classes Java utilitaires
import java.util.HashMap;
import java.util.Map;

// Classe de configuration Kafka pour le producer
@Configuration
public class KafkaProducerConfig {

    // Logger pour tracer les erreurs et retries
    private static final Logger logger = LoggerFactory.getLogger(KafkaProducerConfig.class);

    // Nombre maximum de retries avant d'envoyer au dead-letter topic
    private static final int MAX_RETRIES = 3;
    // Délai entre chaque retry en millisecondes
    private static final long RETRY_INTERVAL_MS = 1000L;

    /**
     * Configure le KafkaTemplate avec les propriétés du producer
     * @return KafkaTemplate configuré pour envoyer des messages String/String
     */
    @Bean
    public KafkaTemplate<String, String> kafkaTemplate(ProducerFactory<String, String> producerFactory) {
        // Création du template avec l'usine de producer
        return new KafkaTemplate<>(producerFactory);
    }

    /**
     * Configure l'usine de producer avec les propriétés Kafka
     * @return ProducerFactory configuré avec retries et serializers
     */
    @Bean
    public ProducerFactory<String, String> producerFactory(
            @Value("${spring.kafka.producer.bootstrap-servers:${spring.kafka.bootstrap-servers:localhost:9092}}") String bootstrapServers) {
        // Construction des propriétés du producer
        Map<String, Object> props = new HashMap<>();
        // Serveur Kafka bootstrap pour la connexion
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        // Sérialiseur pour les clés de message (format String)
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // Sérialiseur pour les valeurs de message (format String)
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        // Nombre maximum d'essais d'envoi côté broker (acks=all pour la fiabilité)
        props.put(ProducerConfig.RETRIES_CONFIG, MAX_RETRIES);
        // Confirmation de tous les replicas pour la durabilité maximale
        props.put(ProducerConfig.ACKS_CONFIG, "all");
        // Batch size pour regrouper les messages et améliorer les performances
        props.put(ProducerConfig.BATCH_SIZE_CONFIG, 16384);
        // Délai d'attente avant d'envoyer un batch incomplet (ms)
        props.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        // Memory buffer total pour les messages en attente d'envoi (octets)
        props.put(ProducerConfig.BUFFER_MEMORY_CONFIG, 33554432);
        // Retourne l'usine de producer configurée
        return new org.springframework.kafka.core.DefaultKafkaProducerFactory<>(props);
    }
}
