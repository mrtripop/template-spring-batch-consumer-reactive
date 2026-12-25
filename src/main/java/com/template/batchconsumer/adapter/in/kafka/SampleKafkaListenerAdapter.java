package com.template.batchconsumer.adapter.in.kafka;

import com.template.batchconsumer.application.port.in.ConsumeMessageUseCase;
import com.template.batchconsumer.application.sample.SamplePayload;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

@Component
public class SampleKafkaListenerAdapter {
    static final String CONSUMER_ID_PROPERTY = "${consumer.sample.id}";
    static final String HEADER_MESSAGE_ID = "message-id";
    static final Set<String> SENSITIVE_HEADERS = Set.of(
            "authorization", "x-api-key", "cookie", "set-cookie", "sasl.jaas.config");
    static final String ATTRIBUTE_KAFKA_PARTITION = "kafka.partition";
    static final String ATTRIBUTE_KAFKA_OFFSET = "kafka.offset";

    private final ConsumeMessageUseCase<SamplePayload> consumeMessageUseCase;
    private final String consumerId;
    private final Duration blockTimeout;

    public SampleKafkaListenerAdapter(
            ConsumeMessageUseCase<SamplePayload> consumeMessageUseCase,
            @Value(CONSUMER_ID_PROPERTY) String consumerId,
            @Value("${consumer.sample.block-timeout-ms:20000}") long blockTimeoutMs) {
        this.consumeMessageUseCase = consumeMessageUseCase;
        this.consumerId = consumerId;
        this.blockTimeout = Duration.ofMillis(blockTimeoutMs);
    }

    @KafkaListener(
            id = CONSUMER_ID_PROPERTY,
            topics = "${consumer.sample.source}",
            concurrency = "${consumer.sample.concurrency}",
            containerFactory = "sampleKafkaListenerContainerFactory")
    public void onMessage(ConsumerRecord<String, SamplePayload> record) {
        consumeMessageUseCase.consume(toEnvelope(record)).block(blockTimeout);
    }

    MessageEnvelope<SamplePayload> toEnvelope(ConsumerRecord<String, SamplePayload> record) {
        Map<String, String> headers = extractHeaders(record.headers());
        String headerMessageId = headers.get(HEADER_MESSAGE_ID);
        String messageId = (headerMessageId != null && !headerMessageId.isBlank())
                ? headerMessageId
                : record.topic() + "-" + record.partition() + "-" + record.offset();

        return new MessageEnvelope<>(
                messageId,
                consumerId,
                record.topic(),
                record.key(),
                headers,
                Map.of(
                        ATTRIBUTE_KAFKA_PARTITION, String.valueOf(record.partition()),
                        ATTRIBUTE_KAFKA_OFFSET, String.valueOf(record.offset())),
                Instant.now(),
                record.value());
    }

    private Map<String, String> extractHeaders(Headers recordHeaders) {
        Map<String, String> headers = new LinkedHashMap<>();
        for (Header header : recordHeaders) {
            String key = header.key();
            byte[] value = header.value();
            if (key == null || value == null) {
                continue;
            }
            if (SENSITIVE_HEADERS.contains(key.toLowerCase(Locale.ROOT))) {
                continue;
            }
            headers.put(key, new String(value, StandardCharsets.UTF_8));
        }
        return headers;
    }
}
