package ru.ddia.kafka.producer;

import org.junit.jupiter.api.Test;
import ru.ddia.kafka.event.Event;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.List;
import java.util.Random;
import java.util.stream.IntStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class EventGeneratorTest {
    private static final Instant NOW = Instant.parse("2026-11-28T10:00:00Z");
    private static final Clock CLOCK = Clock.fixed(NOW, ZoneOffset.UTC);

    @Test
    void assignsDifferentUsersAndSequencesThemIndividually() {
        var first = generator("producer-1", 0);
        var second = generator("producer-2", 0);

        var firstEvents = IntStream.range(0, 6).mapToObj(index -> first.next()).toList();
        var secondUsers = IntStream.range(0, 6).mapToObj(index -> second.next().userId()).toList();
        var firstUsers = firstEvents.stream().map(Event::userId).toList();

        assertEquals(3, new HashSet<>(firstUsers).size());
        assertTrue(firstUsers.stream().noneMatch(secondUsers::contains));
        assertEquals(firstUsers.subList(0, 3), firstUsers.subList(3, 6));
        assertEquals(List.of(1L, 1L, 1L, 2L, 2L, 2L), firstEvents.stream().map(Event::seq).toList());
        assertEquals(6, new HashSet<>(firstEvents.stream().map(Event::eventId).toList()).size());
        assertTrue(firstEvents.stream().allMatch(event -> NOW.equals(event.producedAt())));
    }

    @Test
    void encodesPoisonAsAStableFlagWithTheConfiguredRate() {
        var generator = generator("producer-1", 0.02);
        long poisons = IntStream.range(0, 10_000)
            .mapToObj(index -> generator.next())
            .filter(event -> event.payload().path("poison").asBoolean())
            .count();

        assertTrue(poisons >= 150 && poisons <= 250, "Poison events: " + poisons);
    }

    @Test
    void supportsUserIdAndAnActualNullKey() {
        var event = generator("producer-1", 0).next();

        assertEquals(event.userId(), KeyMode.parse("user_id").key(event));
        assertNull(KeyMode.parse("none").key(event));
    }

    @Test
    void aNewRunUsesDifferentUsersStartingFromOne() {
        var oldRun = generator("producer-1", 0).next();
        var newRun = new EventGenerator("producer-1", "run-b", 3, 0, CLOCK, new Random(1)).next();

        assertEquals(1, newRun.seq());
        assertNotEquals(oldRun.userId(), newRun.userId());
    }

    private EventGenerator generator(String producerId, double poisonRate) {
        return new EventGenerator(producerId, "run-a", 3, poisonRate, CLOCK, new Random(1));
    }
}
