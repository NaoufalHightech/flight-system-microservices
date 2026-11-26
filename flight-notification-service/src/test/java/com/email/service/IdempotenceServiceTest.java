package com.email.service;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.Mock;
import org.mockito.junit.jupiter.MockitoExtension;
import org.springframework.data.redis.core.RedisTemplate;
import org.springframework.data.redis.core.ValueOperations;

import java.time.Duration;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@ExtendWith(MockitoExtension.class)
class IdempotenceServiceTest {

    @Mock
    private RedisTemplate<String, String> redisTemplate;

    @Mock
    private ValueOperations<String, String> valueOperations;

    private IdempotenceService idempotenceService;

    @BeforeEach
    void setUp() {
        idempotenceService = new IdempotenceService(redisTemplate, 30);
    }

    @Test
    void isDuplicate_ShouldSetTtlAtomicallyForNewEvent() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent("idempotence:email:event:event-1", "1", Duration.ofSeconds(30)))
                .thenReturn(true);

        assertFalse(idempotenceService.isDuplicate("event-1"));

        verify(valueOperations).setIfAbsent("idempotence:email:event:event-1", "1", Duration.ofSeconds(30));
    }

    @Test
    void isDuplicate_ShouldReturnTrueForExistingEvent() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent("idempotence:email:event:event-1", "1", Duration.ofSeconds(30)))
                .thenReturn(false);

        assertTrue(idempotenceService.isDuplicate("event-1"));
    }

    @Test
    void isDuplicate_ShouldFailWhenRedisDoesNotConfirmClaim() {
        when(redisTemplate.opsForValue()).thenReturn(valueOperations);
        when(valueOperations.setIfAbsent("idempotence:email:event:event-1", "1", Duration.ofSeconds(30)))
                .thenReturn(null);

        assertThrows(IllegalStateException.class, () -> idempotenceService.isDuplicate("event-1"));
    }

    @Test
    void release_ShouldDeleteClaim() {
        idempotenceService.release("event-1");

        verify(redisTemplate).delete("idempotence:email:event:event-1");
    }
}