package com.flight.booking.kafka;

// Support Spring pour les tests avec assertions
import org.junit.jupiter.api.Test;
// Annotation pour les tests d'intégration Spring
import org.springframework.beans.factory.annotation.Autowired;
// Template Kafka pour envoyer des messages dans les tests
import org.springframework.boot.test.context.SpringBootTest;
// Embedded Kafka pour les tests sans broker externe
import org.springframework.kafka.test.context.EmbeddedKafka;
// Rules JUnit pour la gestion du contexte
import org.springframework.test.context.junit.jupiter.SpringExtension;
// Consumer test pour vérifier la réception des messages
import org.springframework.kafka.test.utils.KafkaTestUtils;
// Groupes de tests JUnit
import org.junit.jupiter.api.Tag;
// Assertions JUnit 5
import static org.junit.jupiter.api.Assertions.*;
// Template Kafka consumer pour les tests
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
// Propriétés Kafka
import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

// Test d'intégration Kafka pour valider le flux Producer → Consumer
@SpringBootTest
@EmbeddedKafka(partitions = 1, topics = {"flight.email.topic"}, brokerProperties = {
        "listeners=PLAINTEXT://localhost:9092"
})
@Tag("kafka-integration")
class KafkaOutboxIntegrationTest {

    // Template Kafka injecté pour envoyer des messages
    @Autowired
    private org.springframework.kafka.core.KafkaTemplate<String, String> kafkaTemplate;

    /**
     * Test que le KafkaTemplate peut envoyer un message sur le topic
     * Vérifie la configuration du producer avec Embedded Kafka
     */
    @Test
    void shouldSendAndReceiveMessage() {
        // Crée un consumer pour lire les messages du topic
        Properties consumerProps = new Properties();
        consumerProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092");
        consumerProps.put(ConsumerConfig.GROUP_ID_CONFIG, "test-group");
        consumerProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class.getName());
        consumerProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");

        // Envoie un message de test sur le topic
        String testMessage = "{\"eventUuid\":\"test-123\",\"messageBody\":\"Test\"}";
        kafkaTemplate.send("flight.email.topic", testMessage);

        // Attend la livraison du message
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(consumerProps)) {
            consumer.subscribe(Collections.singletonList("flight.email.topic"));
            // Poll les messages avec un timeout de 5 secondes
            var records = consumer.poll(Duration.ofSeconds(5));
            // Vérifie qu'un message a été reçu
            assertTrue(records.count() > 0, "Le message devrait être reçu par le consumer");
        }
    }

    /**
     * Test que l'envoi avec clé (eventUuid) fonctionne correctement
     * La clé est utilisée pour le partitionnement et l'idempotence
     */
    @Test
    void shouldSendMessageWithKey() {
        // Génère une clé unique pour le message
        String eventUuid = "test-event-uuid-" + System.currentTimeMillis();
        // Message JSON de test
        String testMessage = "{\"eventUuid\":\"" + eventUuid + "\",\"messageBody\":\"Test\"}";

        // Envoie le message avec la clé eventUuid
        var future = kafkaTemplate.send("flight.email.topic", eventUuid, testMessage);

        // Attend la confirmation d'envoi
        try {
            var result = future.get(5, java.util.concurrent.TimeUnit.SECONDS);
            // Vérifie que le message a été envoyé avec succès
            assertNotNull(result.getRecordMetadata(), "Le message devrait avoir des métadonnées");
            assertEquals("flight.email.topic", result.getRecordMetadata().topic(), "Le topic devrait correspondre");
        } catch (java.lang.InterruptedException | java.util.concurrent.TimeoutException | java.util.concurrent.ExecutionException e) {
            fail("Timeout ou interruption en attendant la confirmation d'envoi: " + e.getMessage());
        }
    }
}
