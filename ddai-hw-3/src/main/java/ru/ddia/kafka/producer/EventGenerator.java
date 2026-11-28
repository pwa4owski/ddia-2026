package ru.ddia.kafka.producer;

import ru.ddia.kafka.event.Event;
import ru.ddia.kafka.event.EventType;
import tools.jackson.databind.node.JsonNodeFactory;

import java.time.Clock;
import java.util.UUID;
import java.util.random.RandomGenerator;

final class EventGenerator {
    private final String userPrefix;
    private final long[] sequences;
    private final double poisonRate;
    private final Clock clock;
    private final RandomGenerator random;
    private final EventType[] eventTypes = EventType.values();
    private int nextUser;

    EventGenerator(String producerId, String runId, int users, double poisonRate,
                   Clock clock, RandomGenerator random) {
        if (!producerId.matches("[a-zA-Z0-9_-]+") || !runId.matches("[a-zA-Z0-9_-]+")) {
            throw new IllegalArgumentException("Producer and run IDs must contain only letters, digits, '_' or '-'");
        }
        if (users < 1) {
            throw new IllegalArgumentException("USERS_PER_PRODUCER must be positive");
        }
        if (!(poisonRate >= 0 && poisonRate <= 1)) {
            throw new IllegalArgumentException("POISON_RATE must be between 0 and 1");
        }
        this.userPrefix = producerId + ":" + runId + ":";
        this.sequences = new long[users];
        this.poisonRate = poisonRate;
        this.clock = clock;
        this.random = random;
    }

    Event next() {
        int user = nextUser;
        nextUser = (nextUser + 1) % sequences.length;
        var type = eventTypes[random.nextInt(eventTypes.length)];
        var payload = JsonNodeFactory.instance.objectNode().put("poison", random.nextDouble() < poisonRate);
        return new Event(UUID.randomUUID(), userPrefix + (user + 1), type, ++sequences[user],
            clock.instant(), payload);
    }
}
