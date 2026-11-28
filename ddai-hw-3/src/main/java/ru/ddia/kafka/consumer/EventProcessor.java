package ru.ddia.kafka.consumer;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.stereotype.Component;
import ru.ddia.kafka.event.Event;

@Component
@Profile("consumer")
final class EventProcessor {
    private final long processingDelayMs;

    EventProcessor(@Value("${hw3.processing-delay-ms}") long processingDelayMs) {
        if (processingDelayMs < 0 || processingDelayMs > 10_000) {
            throw new IllegalArgumentException("PROCESSING_DELAY_MS must be between 0 and 10000");
        }
        this.processingDelayMs = processingDelayMs;
    }

    void process(Event event) throws InterruptedException {
        Thread.sleep(processingDelayMs);
        if (event.payload().path("poison").asBoolean(false)) {
            throw new PoisonEventException(event.eventId());
        }
    }
}
