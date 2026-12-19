package com.template.batchconsumer.domain.model;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;

public record MessageEnvelope<T>(
        String messageId,
        String consumerId,
        String source,
        String routingKey,
        Map<String, String> headers,
        Map<String, String> attributes,
        Instant receivedAt,
        T payload) {

    public MessageEnvelope {
        if (messageId == null || messageId.isBlank()) {
            throw new IllegalArgumentException("messageId must not be blank");
        }
        if (consumerId == null || consumerId.isBlank()) {
            throw new IllegalArgumentException("consumerId must not be blank");
        }
        if (source == null || source.isBlank()) {
            throw new IllegalArgumentException("source must not be blank");
        }
        Objects.requireNonNull(receivedAt, "receivedAt must not be null");
        Objects.requireNonNull(payload, "payload must not be null");
        headers = headers == null ? Map.of() : Map.copyOf(headers);
        attributes = attributes == null ? Map.of() : Map.copyOf(attributes);
    }
}
