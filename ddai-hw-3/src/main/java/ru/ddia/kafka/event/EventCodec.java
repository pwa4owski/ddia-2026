package ru.ddia.kafka.event;

import org.springframework.stereotype.Component;
import tools.jackson.databind.json.JsonMapper;

@Component
public final class EventCodec {
    private final JsonMapper mapper;

    public EventCodec(JsonMapper mapper) {
        this.mapper = mapper;
    }

    public String encode(Event event) {
        return mapper.writeValueAsString(event);
    }

    public Event decode(String json) {
        return mapper.readValue(json, Event.class);
    }
}
