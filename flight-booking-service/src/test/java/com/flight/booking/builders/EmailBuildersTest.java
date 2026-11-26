package com.flight.booking.builders;

// Assertions JUnit 5
import static org.junit.jupiter.api.Assertions.*;
// Test JUnit 5
import org.junit.jupiter.api.Test;

// Test unitaire pour EmailBuilders
// Vérifie la sérialisation JSON et la présence de l'eventUuid
class EmailBuildersTest {

    /**
     * Test que buildEmailEvent produit un JSON valide avec l'eventUuid
     */
    @Test
    void shouldBuildEmailEventWithEventUuid() {
        // Prépare le payload de test
        String payload = "{\"bookingId\":1,\"userId\":1,\"flightId\":1}";
        // Prépare l'eventUuid de test
        String eventUuid = "test-uuid-123";

        // Construit l'événement email
        String result = EmailBuilders.buildEmailEvent(payload, eventUuid);

        // Vérifie que le résultat contient l'eventUuid
        assertNotNull(result, "Le résultat ne devrait pas être null");
        assertTrue(result.contains(eventUuid), "Le JSON devrait contenir l'eventUuid");
        // Vérifie que le résultat contient les champs attendus
        assertTrue(result.contains("eventUuid"), "Le JSON devrait contenir le champ eventUuid");
        assertTrue(result.contains("messageBody"), "Le JSON devrait contenir le champ messageBody");
        assertTrue(result.contains("producer"), "Le JSON devrait contenir le champ producer");
        assertTrue(result.contains("eventTime"), "Le JSON devrait contenir le champ eventTime");
        assertTrue(result.contains("data"), "Le JSON devrait contenir le champ data");
    }

    /**
     * Test que buildEmailEvent inclut le payload dans le champ data
     */
    @Test
    void shouldIncludePayloadInData() {
        // Prépare le payload avec des données spécifiques
        String payload = "{\"bookingId\":42,\"userId\":99}";
        String eventUuid = "uuid-456";

        // Construit l'événement email
        String result = EmailBuilders.buildEmailEvent(payload, eventUuid);

        // Vérifie que le payload est inclus dans le JSON
        assertTrue(result.contains("bookingId"), "Le JSON devrait contenir bookingId");
        assertTrue(result.contains("42"), "Le JSON devrait contenir la valeur 42");
    }

    /**
     * Test que buildEmailEvent fonctionne avec différents eventUuid
     */
    @Test
    void shouldHandleDifferentEventUuids() {
        // Premier eventUuid
        String uuid1 = "uuid-first";
        String result1 = EmailBuilders.buildEmailEvent("{}", uuid1);
        assertTrue(result1.contains(uuid1), "Le premier résultat devrait contenir uuid1");

        // Deuxième eventUuid différent
        String uuid2 = "uuid-second";
        String result2 = EmailBuilders.buildEmailEvent("{}", uuid2);
        assertTrue(result2.contains(uuid2), "Le deuxième résultat devrait contenir uuid2");

        // Vérifie que les résultats sont différents
        assertNotEquals(result1, result2, "Les résultats devraient être différents pour des UUID différents");
    }
}
