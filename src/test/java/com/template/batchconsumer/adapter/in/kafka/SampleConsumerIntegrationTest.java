package com.template.batchconsumer.adapter.in.kafka;

import com.github.dockerjava.api.command.InspectContainerResponse;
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
import org.apache.kafka.common.header.Header;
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
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.images.builder.Transferable;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;

@Testcontainers
@SpringBootTest
@DisplayName("Sample consumer end-to-end (real Kafka broker)")
class SampleConsumerIntegrationTest {
    static {
        if (System.getProperty("api.version") == null) {
            System.setProperty("api.version", "1.41");
        }
    }

    @Container
    static final KafkaTestContainer KAFKA = new KafkaTestContainer("apache/kafka:3.9.0");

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

    private static String readHeader(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        assertThat(header).as("DLQ header '%s'", name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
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

                ConsumerRecord<String, byte[]> dltRecord = pollForKey(dltConsumer, key, Duration.ofSeconds(90));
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

                ConsumerRecord<String, byte[]> dltRecord = pollForKey(dltConsumer, key, Duration.ofSeconds(20));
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

    private static final class KafkaTestContainer extends GenericContainer<KafkaTestContainer> {
        private static final int KAFKA_PORT = 9092;
        private static final int CONTROLLER_PORT = 9094;
        private static final String CLUSTER_ID = "4L6g3nShT-eMCtK--X86sw";
        private static final String START_SCRIPT_PATH = "/tmp/testcontainers_start.sh";

        KafkaTestContainer(String dockerImageName) {
            super(DockerImageName.parse(dockerImageName));
            withExposedPorts(KAFKA_PORT);
            withEnv("CLUSTER_ID", CLUSTER_ID);
            withEnv("KAFKA_NODE_ID", "1");
            withEnv("KAFKA_PROCESS_ROLES", "broker,controller");
            withEnv("KAFKA_LISTENERS",
                    "PLAINTEXT://0.0.0.0:" + KAFKA_PORT + ",CONTROLLER://0.0.0.0:" + CONTROLLER_PORT);
            withEnv("KAFKA_LISTENER_SECURITY_PROTOCOL_MAP", "CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT");
            withEnv("KAFKA_CONTROLLER_LISTENER_NAMES", "CONTROLLER");
            withEnv("KAFKA_INTER_BROKER_LISTENER_NAME", "PLAINTEXT");
            withEnv("KAFKA_CONTROLLER_QUORUM_VOTERS", "1@localhost:" + CONTROLLER_PORT);
            withEnv("KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR", "1");
            withCommand("sh", "-c",
                    "while [ ! -f " + START_SCRIPT_PATH + " ]; do sleep 0.1; done; " + START_SCRIPT_PATH);
            waitingFor(Wait.forLogMessage(".*Transitioning from RECOVERY to RUNNING.*", 1));
        }

        @Override
        protected void containerIsStarting(InspectContainerResponse containerInfo) {
            String advertisedListeners = "PLAINTEXT://" + getHost() + ":" + getMappedPort(KAFKA_PORT)
                    + ",CONTROLLER://localhost:" + CONTROLLER_PORT;
            String script = "#!/bin/bash\n"
                    + "export KAFKA_ADVERTISED_LISTENERS=" + advertisedListeners + "\n"
                    + "/etc/kafka/docker/run\n";
            copyFileToContainer(Transferable.of(script, 0777), START_SCRIPT_PATH);
        }

        String getBootstrapServers() {
            return getHost() + ":" + getMappedPort(KAFKA_PORT);
        }
    }
}
