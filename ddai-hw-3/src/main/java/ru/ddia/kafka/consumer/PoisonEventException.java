package ru.ddia.kafka.consumer;

import java.util.UUID;

final class PoisonEventException extends RuntimeException {
    PoisonEventException(UUID eventId) {
        super("Poison event " + eventId);
    }
}
