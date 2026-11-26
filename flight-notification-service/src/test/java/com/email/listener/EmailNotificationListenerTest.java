package com.email.listener;

import com.email.dto.EmailEvent;
import com.email.service.IdempotenceService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.kafka.support.Acknowledgment;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class EmailNotificationListenerTest {

    @Mock
    private IdempotenceService idempotenceService;

    @Mock
    private Acknowledgment acknowledgment;

    @Test
    void consumeEmailEvent_ShouldAcknowledgeProcessedEvent() {
        when(idempotenceService.isDuplicate("event-1")).thenReturn(false);

        EmailNotificationListener listener = new EmailNotificationListener(idempotenceService);
        listener.consumeEmailEvent(record(validEvent()), acknowledgment);

        verify(acknowledgment).acknowledge();
    }

    @Test
    void consumeEmailEvent_ShouldAcknowledgeDuplicateWithoutProcessing() {
        when(idempotenceService.isDuplicate("event-1")).thenReturn(true);

        EmailNotificationListener listener = new EmailNotificationListener(idempotenceService);
        listener.consumeEmailEvent(record(validEvent()), acknowledgment);

        verify(acknowledgment).acknowledge();
    }

    @Test
    void consumeEmailEvent_ShouldNotAcknowledgeAndReleaseClaimWhenProcessingFails() {
        when(idempotenceService.isDuplicate("event-1")).thenReturn(false);
        EmailNotificationListener listener = spy(new EmailNotificationListener(idempotenceService));
        doThrow(new IllegalStateException("email service unavailable"))
                .when(listener).processEmailEvent(any(EmailEvent.class));

        assertThrows(IllegalStateException.class,
                () -> listener.consumeEmailEvent(record(validEvent()), acknowledgment));

        verify(idempotenceService).release("event-1");
        verify(acknowledgment, never()).acknowledge();
    }

    @Test
    void consumeEmailEvent_ShouldAcknowledgeMalformedEvent() {
        EmailNotificationListener listener = new EmailNotificationListener(idempotenceService);

        listener.consumeEmailEvent(record("not-json"), acknowledgment);

        verify(acknowledgment).acknowledge();
        verify(idempotenceService, never()).isDuplicate(any());
    }

    private ConsumerRecord<String, String> record(String value) {
        return new ConsumerRecord<>("flight.email.topic", 0, 0L, "key", value);
    }

    private String validEvent() {
        return "{\"eventUuid\":\"event-1\",\"messageBody\":\"booking\","
                + "\"producer\":\"booking\",\"eventTime\":\"2026-11-26T12:00:00Z\",\"data\":\"{}\"}";
    }
}