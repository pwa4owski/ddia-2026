package ru.ddia.kafka.consumer;

import org.junit.jupiter.api.Test;
import ru.ddia.kafka.event.Event;
import ru.ddia.kafka.event.EventType;
import tools.jackson.databind.node.JsonNodeFactory;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventProcessorTest {
    @Test
    void acceptsOrdinaryEvents() {
        var processor = new EventProcessor(0);

        assertDoesNotThrow(() -> processor.process(event(false)));
    }

    @Test
    void theSamePoisonEventFailsOnEveryAttempt() {
        var processor = new EventProcessor(0);
        var event = event(true);

        for (int attempt = 1; attempt <= 3; attempt++) {
            var failure = assertThrows(PoisonEventException.class, () -> processor.process(event));
            assertTrue(failure.getMessage().contains(event.eventId().toString()));
        }
    }

    private Event event(boolean poison) {
        return new Event(UUID.randomUUID(), "user-1", EventType.PAGE_VIEW, 1, Instant.EPOCH,
            JsonNodeFactory.instance.objectNode().put("poison", poison));
    }
}
