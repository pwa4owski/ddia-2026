package ru.ddia.kafka.event;

import com.fasterxml.jackson.annotation.JsonFormat;
import com.fasterxml.jackson.annotation.JsonProperty;
import tools.jackson.databind.JsonNode;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

public record Event(
    @JsonProperty("event_id") UUID eventId,
    @JsonProperty("user_id") String userId,
    @JsonProperty("type") EventType type,
    @JsonProperty("seq") long seq,
    @JsonProperty("produced_at") @JsonFormat(shape = JsonFormat.Shape.STRING) Instant producedAt,
    @JsonProperty("payload") JsonNode payload
) {
    public Event {
        Objects.requireNonNull(eventId, "event_id");
        if (userId == null || userId.isBlank()) {
            throw new IllegalArgumentException("user_id must not be blank");
        }
        Objects.requireNonNull(type, "type");
        if (seq < 1) {
            throw new IllegalArgumentException("seq must be positive");
        }
        Objects.requireNonNull(producedAt, "produced_at");
        Objects.requireNonNull(payload, "payload");
    }
}
