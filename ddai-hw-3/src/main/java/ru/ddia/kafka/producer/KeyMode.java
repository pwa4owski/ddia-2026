package ru.ddia.kafka.producer;

import ru.ddia.kafka.event.Event;

enum KeyMode {
    USER_ID,
    NONE;

    static KeyMode parse(String value) {
        return switch (value) {
            case "user_id" -> USER_ID;
            case "none" -> NONE;
            default -> throw new IllegalArgumentException("KEY_MODE must be user_id or none");
        };
    }

    String key(Event event) {
        return this == USER_ID ? event.userId() : null;
    }
}
