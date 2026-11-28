package ru.ddia.kafka.observability;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import ru.ddia.kafka.event.Event;
import ru.ddia.kafka.event.EventType;
import tools.jackson.databind.node.JsonNodeFactory;

import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ProducerMetricsTest {
    @TempDir
    Path directory;

    @Test
    void distinguishesAMissingTailFromAnUnrecordedAckForAnEventInKafka() throws Exception {
        var acked = event(1);
        var ackUnknown = event(2);
        var missingTail = event(3);
        try (var journal = ProducerJournal.open(directory)) {
            journal.produced(acked);
            journal.acked(acked.eventId());
            journal.produced(ackUnknown);
            journal.produced(missingTail);
            journal.failed(missingTail.eventId());
        }
        ProducerJournal.recordRebalance(directory, 1);
        ProducerJournal.recordRebalance(directory, 1);
        ProducerJournal.recordRebalance(directory, 2);

        var expected = new TreeMap<String, Long>();
        var metrics = ProducerMetrics.read(directory, (user, seq) -> expected.merge(user, seq, Math::max));
        metrics.observeKafka(acked.eventId());
        metrics.observeKafka(ackUnknown.eventId());
        metrics.observeKafka(UUID.randomUUID());
        var counters = metrics.counters();

        assertEquals(Map.of("user-1", 3L), expected);
        assertEquals(3, counters.produced());
        assertEquals(1, counters.acked());
        assertEquals(1, counters.failed());
        assertEquals(1, counters.missingInKafka());
        assertEquals(1, counters.unackedInKafka());
        assertEquals(1, counters.withoutJournal());
        assertEquals(2, counters.rebalances());
    }

    private Event event(long seq) {
        return new Event(UUID.randomUUID(), "user-1", EventType.PAGE_VIEW, seq, Instant.EPOCH,
            JsonNodeFactory.instance.objectNode());
    }
}
