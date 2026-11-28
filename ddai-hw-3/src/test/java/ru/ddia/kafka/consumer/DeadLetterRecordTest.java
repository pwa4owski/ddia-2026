package ru.ddia.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

class DeadLetterRecordTest {
    @Test
    void keepsTheOriginalPayloadAndNullKeyWithFailureContext() {
        var source = new ConsumerRecord<String, String>("events", 2, 27, null, "{\"payload\":{\"poison\":true}}");
        var dlt = DeadLetterRecord.from(source, new IllegalArgumentException("poison"));

        assertEquals("events.dlt", dlt.topic());
        assertNull(dlt.key());
        assertEquals(source.value(), dlt.value());
        assertEquals("events", text(dlt.headers().lastHeader("original-topic")));
        assertEquals("2", text(dlt.headers().lastHeader("original-partition")));
        assertEquals("27", text(dlt.headers().lastHeader("original-offset")));
        assertEquals("poison", text(dlt.headers().lastHeader("error-reason")));
    }

    private String text(Header header) {
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
