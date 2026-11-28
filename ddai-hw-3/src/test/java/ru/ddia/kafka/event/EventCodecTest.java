package ru.ddia.kafka.event;

import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

class EventCodecTest {
    private final JsonMapper mapper = JsonMapper.builder().build();
    private final EventCodec codec = new EventCodec(mapper);

    @Test
    void usesTheKafkaWireContractAndPreservesPayloadAndIdentity() {
        var payload = mapper.readTree("{\"poison\":true,\"items\":[1,2]}");
        var event = new Event(UUID.fromString("720e54aa-6dbf-4c68-96e4-284027bea03b"),
            "p2-u1", EventType.ADD_TO_CART, 1, Instant.parse("2026-11-27T09:10:11Z"), payload);

        String json = codec.encode(event);

        assertEquals(mapper.readTree("""
            {
              "event_id": "720e54aa-6dbf-4c68-96e4-284027bea03b",
              "user_id": "p2-u1",
              "type": "add_to_cart",
              "seq": 1,
              "produced_at": "2026-11-27T09:10:11Z",
              "payload": {"poison": true, "items": [1,2]}
            }
            """), mapper.readTree(json));
        assertEquals(event, codec.decode(json));
    }

    @Test
    void rejectsASequenceThatStartsAtZero() {
        assertThrows(IllegalArgumentException.class,
            () -> new Event(UUID.randomUUID(), "p1-u1", EventType.PAGE_VIEW, 0,
                Instant.EPOCH, mapper.readTree("null")));
    }
}
