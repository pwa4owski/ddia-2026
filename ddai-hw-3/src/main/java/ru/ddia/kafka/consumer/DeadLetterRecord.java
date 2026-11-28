package ru.ddia.kafka.consumer;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.internals.RecordHeaders;

import java.nio.charset.StandardCharsets;

final class DeadLetterRecord {
    static final String TOPIC = "events.dlt";

    private DeadLetterRecord() {
    }

    static ProducerRecord<String, String> from(ConsumerRecord<String, String> source, Exception failure) {
        var headers = new RecordHeaders(source.headers());
        put(headers, "original-topic", source.topic());
        put(headers, "original-partition", Integer.toString(source.partition()));
        put(headers, "original-offset", Long.toString(source.offset()));
        String reason = failure.getMessage();
        put(headers, "error-reason", reason == null ? failure.getClass().getSimpleName() : reason);
        return new ProducerRecord<>(TOPIC, null, null, source.key(), source.value(), headers);
    }

    private static void put(RecordHeaders headers, String name, String value) {
        headers.remove(name).add(name, value.getBytes(StandardCharsets.UTF_8));
    }
}
