package com.template.batchconsumer.adapter.in.kafka;

import com.template.batchconsumer.application.port.in.ConsumeMessageUseCase;
import com.template.batchconsumer.application.sample.SamplePayload;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;
import com.template.batchconsumer.fixture.SampleFixture;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Sample Kafka listener adapter")
class SampleKafkaListenerAdapterTest {

    @SuppressWarnings("unchecked")
    private final ConsumeMessageUseCase<SamplePayload> consumeMessageUseCase = Mockito.mock(ConsumeMessageUseCase.class);
    private final SampleKafkaListenerAdapter adapter = new SampleKafkaListenerAdapter(
            consumeMessageUseCase, SampleFixture.CONSUMER_ID, SampleFixture.BLOCK_TIMEOUT_MS);

    @Test
    @DisplayName("converts a ConsumerRecord into a MessageEnvelope, copying every field")
    void toEnvelopeCopiesAllRecordFields() {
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
                .containsEntry(SampleKafkaListenerAdapter.ATTR_KAFKA_PARTITION, String.valueOf(partition))
                .containsEntry(SampleKafkaListenerAdapter.ATTR_KAFKA_OFFSET, String.valueOf(offset));
        assertThat(envelope.receivedAt()).isNotNull();
        assertThat(envelope.payload()).isEqualTo(payload);
    }

    @Test
    @DisplayName("bridges onMessage by blocking on the composed use-case Mono")
    void onMessageBlocksOnComposedUseCaseMono() {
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
