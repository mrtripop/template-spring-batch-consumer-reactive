package com.template.batchconsumer.domain.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.entry;

@DisplayName("MessageEnvelope")
class MessageEnvelopeTest {

    private static final String MESSAGE_ID = "msg-1";
    private static final String CONSUMER_ID = "sample-consumer";
    private static final String SOURCE = "sample-events";
    private static final String ROUTING_KEY = "order-123";
    private static final String PAYLOAD = "payload-body";
    private static final Instant RECEIVED_AT = Instant.parse("2026-01-01T00:00:00Z");

    @Nested
    @DisplayName("when constructed with valid broker-neutral fields")
    class ValidConstruction {

        @Test
        @DisplayName("preserves all fields and defensively copies headers and attributes")
        void preservesAllFieldsAndDefensivelyCopiesMaps() {
            // Arrange
            String headerKey = "traceparent";
            String headerValue = "00-abc";
            String attributeKey = "kafka.partition";
            String attributeValue = "2";
            String mutatedKey = "mutated";
            String mutatedValue = "after-construction";
            Map<String, String> headers = new HashMap<>();
            headers.put(headerKey, headerValue);
            Map<String, String> attributes = new HashMap<>();
            attributes.put(attributeKey, attributeValue);

            // Act
            MessageEnvelope<String> envelope = new MessageEnvelope<>(
                    MESSAGE_ID, CONSUMER_ID, SOURCE, ROUTING_KEY, headers, attributes, RECEIVED_AT, PAYLOAD);
            headers.put(mutatedKey, mutatedValue);
            attributes.put(mutatedKey, mutatedValue);

            // Assert
            assertThat(envelope.messageId()).isEqualTo(MESSAGE_ID);
            assertThat(envelope.consumerId()).isEqualTo(CONSUMER_ID);
            assertThat(envelope.source()).isEqualTo(SOURCE);
            assertThat(envelope.routingKey()).isEqualTo(ROUTING_KEY);
            assertThat(envelope.headers()).containsExactly(entry(headerKey, headerValue));
            assertThat(envelope.attributes()).containsExactly(entry(attributeKey, attributeValue));
            assertThat(envelope.receivedAt()).isEqualTo(RECEIVED_AT);
            assertThat(envelope.payload()).isEqualTo(PAYLOAD);
            assertThatThrownBy(() -> envelope.headers().put(mutatedKey, mutatedValue))
                    .isInstanceOf(UnsupportedOperationException.class);
            assertThatThrownBy(() -> envelope.attributes().put(mutatedKey, mutatedValue))
                    .isInstanceOf(UnsupportedOperationException.class);
        }

        @Test
        @DisplayName("defaults null headers and attributes to empty maps and preserves null routingKey")
        void defaultsNullMapsToEmpty() {
            // Arrange & Act
            MessageEnvelope<String> envelope = new MessageEnvelope<>(
                    MESSAGE_ID, CONSUMER_ID, SOURCE, null, null, null, RECEIVED_AT, PAYLOAD);

            // Assert
            assertThat(envelope.routingKey()).isNull();
            assertThat(envelope.headers()).isEmpty();
            assertThat(envelope.attributes()).isEmpty();
        }
    }

    @Nested
    @DisplayName("when constructed with missing required fields")
    class InvalidConstruction {

        @Test
        @DisplayName("rejects blank or null identifiers and null receivedAt or payload")
        void rejectsMissingRequiredFields() {
            // Arrange
            String blankValue = "   ";

            // Act & Assert
            assertThatThrownBy(() -> new MessageEnvelope<>(
                    blankValue, CONSUMER_ID, SOURCE, ROUTING_KEY, Map.of(), Map.of(), RECEIVED_AT, PAYLOAD))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>(
                    null, CONSUMER_ID, SOURCE, ROUTING_KEY, Map.of(), Map.of(), RECEIVED_AT, PAYLOAD))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>(
                    MESSAGE_ID, blankValue, SOURCE, ROUTING_KEY, Map.of(), Map.of(), RECEIVED_AT, PAYLOAD))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>(
                    MESSAGE_ID, null, SOURCE, ROUTING_KEY, Map.of(), Map.of(), RECEIVED_AT, PAYLOAD))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>(
                    MESSAGE_ID, CONSUMER_ID, blankValue, ROUTING_KEY, Map.of(), Map.of(), RECEIVED_AT, PAYLOAD))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>(
                    MESSAGE_ID, CONSUMER_ID, null, ROUTING_KEY, Map.of(), Map.of(), RECEIVED_AT, PAYLOAD))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>(
                    MESSAGE_ID, CONSUMER_ID, SOURCE, ROUTING_KEY, Map.of(), Map.of(), null, PAYLOAD))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>(
                    MESSAGE_ID, CONSUMER_ID, SOURCE, ROUTING_KEY, Map.of(), Map.of(), RECEIVED_AT, null))
                    .isInstanceOf(NullPointerException.class);
        }
    }
}
