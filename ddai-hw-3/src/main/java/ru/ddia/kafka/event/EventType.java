package ru.ddia.kafka.event;

import com.fasterxml.jackson.annotation.JsonProperty;

public enum EventType {
    @JsonProperty("page_view") PAGE_VIEW,
    @JsonProperty("add_to_cart") ADD_TO_CART,
    @JsonProperty("purchase") PURCHASE
}
