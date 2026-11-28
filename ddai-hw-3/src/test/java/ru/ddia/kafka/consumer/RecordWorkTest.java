package ru.ddia.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.errors.TimeoutException;
import org.junit.jupiter.api.Test;
import ru.ddia.kafka.event.EventCodec;
import tools.jackson.databind.json.JsonMapper;

import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class RecordWorkTest {
    private final EventCodec codec = new EventCodec(JsonMapper.builder().build());

    @Test
    void offsetsBecomeCommittableOnlyAfterTheSinkWriteSucceeds() throws Exception {
        var work = new RecordWork(record(false), codec);
        var writes = new AtomicInteger();
        RecordWork.Store store = (event, source) -> {
            if (writes.incrementAndGet() == 1) {
                throw new SQLException("sink unavailable");
            }
        };

        assertThrows(SQLException.class, () -> work.finish(event -> {}, store, dlt -> {
            throw new AssertionError("A normal event must not go to DLT");
        }));
        assertThrows(IllegalStateException.class, work::nextOffset);

        work.finish(event -> {}, store, dlt -> {
            throw new AssertionError("A normal event must not go to DLT");
        });
        assertEquals(28, work.nextOffset().offset());
        assertEquals(2, writes.get());
    }

    @Test
    void retriesDltDeliveryWithoutRepeatingTheThreePoisonAttempts() throws Exception {
        var work = new RecordWork(record(true), codec);
        var attempts = new AtomicInteger();
        var publishes = new AtomicInteger();
        RecordWork.Process poison = event -> {
            attempts.incrementAndGet();
            throw new PoisonEventException(event.eventId());
        };
        RecordWork.Publish publish = dlt -> {
            assertEquals("events.dlt", dlt.topic());
            if (publishes.incrementAndGet() == 1) {
                throw new TimeoutException("DLT unavailable");
            }
        };
        RecordWork.Store store = (event, source) -> {
            throw new AssertionError("A poison event must not reach the sink");
        };

        assertThrows(TimeoutException.class, () -> work.finish(poison, store, publish));
        assertThrows(IllegalStateException.class, work::nextOffset);
        assertEquals(3, attempts.get());

        work.finish(poison, store, publish);
        work.finish(poison, store, publish);

        assertEquals(3, attempts.get());
        assertEquals(2, publishes.get());
        assertEquals(28, work.nextOffset().offset());
    }

    private ConsumerRecord<String, String> record(boolean poison) {
        return new ConsumerRecord<>("events", 1, 27, "u1", """
            {"event_id":"720e54aa-6dbf-4c68-96e4-284027bea03b","user_id":"u1","type":"purchase",
             "seq":1,"produced_at":"2026-11-28T09:00:00Z","payload":{"poison":%b}}
            """.formatted(poison));
    }
}
