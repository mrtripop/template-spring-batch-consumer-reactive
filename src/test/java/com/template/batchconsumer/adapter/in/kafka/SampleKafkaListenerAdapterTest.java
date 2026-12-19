package com.template.batchconsumer.adapter.in.kafka;

import com.template.batchconsumer.application.port.in.ConsumeMessageUseCase;
import com.template.batchconsumer.application.sample.SamplePayload;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;
import com.template.batchconsumer.fixture.SampleFixture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Sample Kafka listener adapter")
class SampleKafkaListenerAdapterTest {

    @SuppressWarnings("unchecked")
    private final ConsumeMessageUseCase<SamplePayload> consumeMessageUseCase = Mockito.mock(ConsumeMessageUseCase.class);
    private final SampleKafkaListenerAdapter adapter = new SampleKafkaListenerAdapter(
            consumeMessageUseCase, SampleFixture.CONSUMER_ID, SampleFixture.BLOCK_TIMEOUT_MS);

    @Nested
    @DisplayName("converting a ConsumerRecord into a MessageEnvelope")
    class ToEnvelope {

        @Test
        @DisplayName("maps every record field into a broker-neutral envelope with a fallback messageId")
        void copiesAllRecordFieldsWithFallbackMessageId() {
            // Arrange
            int partition = 2;
            long offset = 42L;
            String key = "key-1";
            SamplePayload payload = SampleFixture.samplePayload("id-1", "hello");
            ConsumerRecord<String, SamplePayload> record = SampleFixture.consumerRecord(partition, offset, key, payload);

            // Act
            MessageEnvelope<SamplePayload> envelope = adapter.toEnvelope(record);

            // Assert
            assertThat(envelope.messageId()).isEqualTo(SampleFixture.SOURCE + "-" + partition + "-" + offset);
            assertThat(envelope.consumerId()).isEqualTo(SampleFixture.CONSUMER_ID);
            assertThat(envelope.source()).isEqualTo(SampleFixture.SOURCE);
            assertThat(envelope.routingKey()).isEqualTo(key);
            assertThat(envelope.headers()).isEmpty();
            assertThat(envelope.attributes())
                    .containsEntry(SampleKafkaListenerAdapter.ATTRIBUTE_KAFKA_PARTITION, String.valueOf(partition))
                    .containsEntry(SampleKafkaListenerAdapter.ATTRIBUTE_KAFKA_OFFSET, String.valueOf(offset));
            assertThat(envelope.receivedAt()).isNotNull();
            assertThat(envelope.payload()).isEqualTo(payload);
        }

        @Test
        @DisplayName("uses the message-id header as messageId when present and non-blank")
        void usesMessageIdHeaderWhenPresentAndNonBlank() {
            // Arrange
            String headerMessageId = "msg-from-header-123";
            ConsumerRecord<String, SamplePayload> record =
                    SampleFixture.consumerRecord(1, 7L, "key-header", SampleFixture.samplePayload("id-h", "hello"));
            record.headers().add(
                    SampleKafkaListenerAdapter.HEADER_MESSAGE_ID,
                    headerMessageId.getBytes(StandardCharsets.UTF_8));

            // Act
            MessageEnvelope<SamplePayload> envelope = adapter.toEnvelope(record);

            // Assert
            assertThat(envelope.messageId()).isEqualTo(headerMessageId);
        }

        @Test
        @DisplayName("falls back to source, partition, and offset when the message-id header is blank")
        void fallsBackWhenMessageIdHeaderIsBlank() {
            // Arrange
            int partition = 3;
            long offset = 9L;
            ConsumerRecord<String, SamplePayload> record =
                    SampleFixture.consumerRecord(partition, offset, "key-blank", SampleFixture.samplePayload("id-b", "hi"));
            record.headers().add(
                    SampleKafkaListenerAdapter.HEADER_MESSAGE_ID,
                    "   ".getBytes(StandardCharsets.UTF_8));

            // Act
            MessageEnvelope<SamplePayload> envelope = adapter.toEnvelope(record);

            // Assert
            assertThat(envelope.messageId()).isEqualTo(SampleFixture.SOURCE + "-" + partition + "-" + offset);
        }

        @Test
        @DisplayName("redacts sensitive headers case-insensitively while preserving non-sensitive headers")
        void redactsSensitiveHeadersCaseInsensitively() {
            // Arrange
            String traceHeader = "traceparent";
            String traceValue = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
            Map<String, String> sensitiveHeaders = new LinkedHashMap<>();
            sensitiveHeaders.put("Authorization", "Bearer secret-token");
            sensitiveHeaders.put("X-Api-Key", "api-key-value");
            sensitiveHeaders.put("Cookie", "session=abc");
            sensitiveHeaders.put("Set-Cookie", "session=xyz");
            sensitiveHeaders.put("sasl.jaas.config", "org.apache.kafka.common.security.plain.PlainLoginModule required;");

            ConsumerRecord<String, SamplePayload> record =
                    SampleFixture.consumerRecord(0, 1L, "key-sec", SampleFixture.samplePayload("id-s", "payload"));
            record.headers().add(traceHeader, traceValue.getBytes(StandardCharsets.UTF_8));
            sensitiveHeaders.forEach((headerName, headerValue) ->
                    record.headers().add(headerName, headerValue.getBytes(StandardCharsets.UTF_8)));

            // Act
            MessageEnvelope<SamplePayload> envelope = adapter.toEnvelope(record);

            // Assert
            assertThat(envelope.headers())
                    .containsEntry(traceHeader, traceValue)
                    .doesNotContainKeys(sensitiveHeaders.keySet().toArray(String[]::new));
        }

        @Test
        @DisplayName("skips headers with null values safely")
        void skipsHeadersWithNullValuesSafely() {
            // Arrange
            String validHeader = "traceparent";
            String validValue = "00-11111111111111111111111111111111-2222222222222222-01";
            String nullValueHeader = "x-empty";
            ConsumerRecord<String, SamplePayload> record =
                    SampleFixture.consumerRecord(0, 2L, "key-null", SampleFixture.samplePayload("id-n", "payload"));
            record.headers().add(nullValueHeader, null);
            record.headers().add(validHeader, validValue.getBytes(StandardCharsets.UTF_8));

            // Act
            MessageEnvelope<SamplePayload> envelope = adapter.toEnvelope(record);

            // Assert
            assertThat(envelope.headers())
                    .containsEntry(validHeader, validValue)
                    .doesNotContainKey(nullValueHeader);
        }

        @Test
        @DisplayName("skips headers with null keys safely")
        void skipsHeadersWithNullKeysSafely() {
            // Arrange
            String validHeader = "traceparent";
            String validValue = "00-22222222222222222222222222222222-3333333333333333-01";
            // RecordHeader forbids null keys at construction; mock Header to exercise the null-key guard.
            Header nullKeyHeader = Mockito.mock(Header.class);
            Mockito.when(nullKeyHeader.key()).thenReturn(null);
            Mockito.when(nullKeyHeader.value()).thenReturn("orphan-value".getBytes(StandardCharsets.UTF_8));
            ConsumerRecord<String, SamplePayload> record =
                    SampleFixture.consumerRecord(0, 3L, "key-null-key", SampleFixture.samplePayload("id-nk", "payload"));
            record.headers().add(nullKeyHeader);
            record.headers().add(validHeader, validValue.getBytes(StandardCharsets.UTF_8));

            // Act
            MessageEnvelope<SamplePayload> envelope = adapter.toEnvelope(record);

            // Assert
            assertThat(envelope.headers()).containsExactly(Map.entry(validHeader, validValue));
        }
    }

    @Nested
    @DisplayName("bridging onMessage to the use case")
    class OnMessage {

        @Test
        @DisplayName("delegates to consumeMessageUseCase and blocks on the composed Mono")
        void delegatesAndBlocksOnComposedUseCaseMono() {
            // Arrange
            int partition = 0;
            long offset = 0L;
            String key = "key-2";
            SamplePayload payload = SampleFixture.samplePayload("id-2", "hello");
            ConsumerRecord<String, SamplePayload> record = SampleFixture.consumerRecord(partition, offset, key, payload);
            Mockito.when(consumeMessageUseCase.consume(Mockito.any()))
                    .thenReturn(Mono.just(ProcessingOutcome.SUCCESS));

            // Act
            adapter.onMessage(record);

            // Assert
            @SuppressWarnings("unchecked")
            ArgumentCaptor<MessageEnvelope<SamplePayload>> captor = ArgumentCaptor.forClass(MessageEnvelope.class);
            Mockito.verify(consumeMessageUseCase).consume(captor.capture());
            MessageEnvelope<SamplePayload> captured = captor.getValue();
            assertThat(captured.messageId()).isEqualTo(SampleFixture.SOURCE + "-" + partition + "-" + offset);
            assertThat(captured.consumerId()).isEqualTo(SampleFixture.CONSUMER_ID);
            assertThat(captured.source()).isEqualTo(SampleFixture.SOURCE);
            assertThat(captured.routingKey()).isEqualTo(key);
            assertThat(captured.payload()).isEqualTo(payload);
        }
    }
}
