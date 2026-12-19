package com.template.batchconsumer.fixture;

import com.template.batchconsumer.application.sample.SamplePayload;
import com.template.batchconsumer.config.SampleConsumerProperties;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import org.apache.kafka.clients.consumer.ConsumerRecord;

import java.time.Instant;
import java.util.Map;

/** Shared sample-consumer test data — one source of truth for setup and assertions. */
public final class SampleFixture {

    public static final String BROKER = "kafka";
    public static final String CONSUMER_ID = "sample-consumer";
    public static final String UNKNOWN_CONSUMER_ID = "does-not-exist";
    public static final String SOURCE = "sample-events";
    public static final String DLQ_SOURCE = "sample-events-dlt";
    public static final String TOPIC = SOURCE;
    public static final String DLT_TOPIC = DLQ_SOURCE;
    public static final long BLOCK_TIMEOUT_MS = 20_000L;

    private SampleFixture() {
    }

    public static SamplePayload samplePayload(String id, String message) {
        return new SamplePayload(id, message);
    }

    public static MessageEnvelope<SamplePayload> envelope(String routingKey, SamplePayload payload) {
        return new MessageEnvelope<>(
                SOURCE + "-0-0",
                CONSUMER_ID,
                SOURCE,
                routingKey,
                Map.of(),
                Map.of(),
                Instant.EPOCH,
                payload);
    }

    public static ConsumerRecord<String, SamplePayload> consumerRecord(
            int partition, long offset, String key, SamplePayload payload) {
        return new ConsumerRecord<>(TOPIC, partition, offset, key, payload);
    }

    public static SampleConsumerProperties consumerProperties() {
        return new SampleConsumerProperties(
                CONSUMER_ID, BROKER, SOURCE, 3, BLOCK_TIMEOUT_MS, "earliest",
                new SampleConsumerProperties.Retry(3, 1000L, 2.0, 10000L));
    }
}
