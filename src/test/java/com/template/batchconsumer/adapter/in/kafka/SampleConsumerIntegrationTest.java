package com.template.batchconsumer.adapter.in.kafka;

import com.template.batchconsumer.application.sample.SampleMessageProcessor;
import com.template.batchconsumer.application.sample.SamplePayload;
import com.template.batchconsumer.config.KafkaConsumerConfig;
import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import com.template.batchconsumer.domain.exception.RetryableProcessingException;
import com.template.batchconsumer.fixture.SampleFixture;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static com.template.batchconsumer.fixture.KafkaTestHeaders.readHeader;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

@Testcontainers
@SpringBootTest
@DisplayName("Sample consumer end-to-end (real Kafka broker)")
class SampleConsumerIntegrationTest {
    private static final Duration DLT_POLL_TIMEOUT = Duration.ofSeconds(90);

    static {
        if (System.getProperty("api.version") == null) {
            System.setProperty("api.version", "1.41");
        }
    }

    @Container
    static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.0")
            .withEnv("KAFKA_LISTENERS", "PLAINTEXT://0.0.0.0:9092,BROKER://0.0.0.0:9093,CONTROLLER://localhost:9094");

    @DynamicPropertySource
    static void kafkaProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", KAFKA::getBootstrapServers);
    }

    @Autowired
    private KafkaTemplate<Object, Object> kafkaTemplate;

    private KafkaConsumer<String, byte[]> newDltConsumer(String groupId) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, KAFKA.getBootstrapServers());
        props.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        return new KafkaConsumer<>(props);
    }

    private void seekToTail(KafkaConsumer<String, byte[]> consumer) {
        long assignmentDeadline = System.currentTimeMillis() + Duration.ofSeconds(10).toMillis();
        while (consumer.assignment().isEmpty() && System.currentTimeMillis() < assignmentDeadline) {
            consumer.poll(Duration.ofMillis(100));
        }
        Set<TopicPartition> assignment = consumer.assignment();
        assertThat(assignment).as("DLT consumer partition assignment").isNotEmpty();
        consumer.seekToEnd(assignment);
        for (TopicPartition partition : assignment) {
            consumer.position(partition);
        }
    }

    private ConsumerRecord<String, byte[]> pollForKey(
            KafkaConsumer<String, byte[]> consumer, String expectedKey, Duration timeout) {
        long deadline = System.currentTimeMillis() + timeout.toMillis();
        while (System.currentTimeMillis() < deadline) {
            ConsumerRecords<String, byte[]> records = consumer.poll(Duration.ofSeconds(1));
            for (ConsumerRecord<String, byte[]> record : records.records(SampleFixture.DLQ_SOURCE)) {
                if (expectedKey.equals(record.key())) {
                    return record;
                }
            }
        }
        return null;
    }

    private void assertDlqHeaders(ConsumerRecord<String, byte[]> dltRecord, String expectedErrorType) {
        Headers headers = dltRecord.headers();
        assertThat(readHeader(headers, KafkaConsumerConfig.HEADER_DLQ_ORIGINAL_SOURCE))
                .isEqualTo(SampleFixture.SOURCE);
        assertThat(readHeader(headers, KafkaConsumerConfig.HEADER_DLQ_CONSUMER_ID))
                .isEqualTo(SampleFixture.CONSUMER_ID);
        assertThat(readHeader(headers, KafkaConsumerConfig.HEADER_DLQ_ERROR_TYPE))
                .isEqualTo(expectedErrorType);
        String failedAt = readHeader(headers, KafkaConsumerConfig.HEADER_DLQ_FAILED_AT);
        assertThat(failedAt).isNotBlank();
        assertThatCode(() -> Instant.parse(failedAt)).doesNotThrowAnyException();
    }

    @Nested
    @DisplayName("a non-retryable failure")
    class NonRetryableFailure {
        @Test
        @DisplayName("is published to the DLT topic with standard DLQ triage headers")
        void nonRetryableFailureIsPublishedToDltTopicImmediately() {
            String key = "key-fatal";
            try (var dltConsumer = newDltConsumer("dlt-test-non-retryable")) {
                dltConsumer.subscribe(List.of(SampleFixture.DLQ_SOURCE));
                seekToTail(dltConsumer);

                kafkaTemplate.send(new ProducerRecord<>(
                        SampleFixture.SOURCE,
                        key,
                        new SamplePayload("id-fatal", SampleMessageProcessor.NON_RETRYABLE_TRIGGER)));

                ConsumerRecord<String, byte[]> dltRecord = pollForKey(dltConsumer, key, DLT_POLL_TIMEOUT);
                assertThat(dltRecord)
                        .as("DLT record with key '%s' produced by this test's own message", key)
                        .isNotNull();
                assertDlqHeaders(dltRecord, NonRetryableProcessingException.class.getSimpleName());
            }
        }
    }

    @Nested
    @DisplayName("a retryable failure")
    class RetryableFailure {
        @Test
        @DisplayName("exhausts retries and lands in the DLT with standard DLQ triage headers")
        void retryableFailureExhaustsRetriesAndLandsInDlt() {
            String key = "key-retry";
            try (var dltConsumer = newDltConsumer("dlt-test-retryable")) {
                dltConsumer.subscribe(List.of(SampleFixture.DLQ_SOURCE));
                seekToTail(dltConsumer);

                kafkaTemplate.send(new ProducerRecord<>(
                        SampleFixture.SOURCE,
                        key,
                        new SamplePayload("id-retry", SampleMessageProcessor.RETRYABLE_TRIGGER)));

                ConsumerRecord<String, byte[]> dltRecord = pollForKey(dltConsumer, key, DLT_POLL_TIMEOUT);
                assertThat(dltRecord)
                        .as("DLT record with key '%s' produced by this test's own message", key)
                        .isNotNull();
                assertDlqHeaders(dltRecord, RetryableProcessingException.class.getSimpleName());
            }
        }
    }

    @Nested
    @DisplayName("a successful message")
    class SuccessfulMessage {
        @Test
        @DisplayName("never reaches the DLT topic")
        void successfulMessageDoesNotReachDltTopic() {
            try (var dltConsumer = newDltConsumer("dlt-test-success")) {
                dltConsumer.subscribe(List.of(SampleFixture.DLQ_SOURCE));
                seekToTail(dltConsumer);

                kafkaTemplate.send(new ProducerRecord<>(
                        SampleFixture.SOURCE, "key-ok", new SamplePayload("id-ok", "hello")));

                var records = dltConsumer.poll(Duration.ofSeconds(5));
                assertThat(records.count()).isZero();
            }
        }
    }
}
