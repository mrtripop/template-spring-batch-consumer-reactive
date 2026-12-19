package com.template.batchconsumer.config;

import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.sample.SamplePayload;
import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import com.template.batchconsumer.fixture.SampleFixture;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ListenerExecutionFailedException;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.TimestampedException;
import org.springframework.kafka.support.serializer.DeserializationException;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.concurrent.CompletableFuture;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("Kafka consumer config")
class KafkaConsumerConfigTest {

    private static final String BOOTSTRAP_SERVERS = "localhost:9092";

    private final KafkaConsumerConfig config = new KafkaConsumerConfig();

    @Nested
    @DisplayName("consumer factory")
    class SampleConsumerFactory {

        @Test
        @DisplayName("wraps its value deserializer for poison-pill safety")
        void wrapsValueDeserializerForPoisonPillSafety() {
            // Act
            ConsumerFactory<String, SamplePayload> consumerFactory =
                    config.sampleConsumerFactory(BOOTSTRAP_SERVERS, SampleFixture.consumerProperties());

            // Assert
            assertThat(consumerFactory.getValueDeserializer()).isInstanceOf(ErrorHandlingDeserializer.class);
        }

        @Test
        @DisplayName("ignores unknown JSON properties when deserializing payloads")
        void ignoresUnknownJsonProperties() {
            // Arrange
            String expectedId = "payload-1";
            String expectedMessage = "hello";
            byte[] jsonWithUnknownField = """
                    {"id":"%s","message":"%s","unknownField":"ignored"}"""
                    .formatted(expectedId, expectedMessage)
                    .getBytes(StandardCharsets.UTF_8);
            ConsumerFactory<String, SamplePayload> consumerFactory =
                    config.sampleConsumerFactory(BOOTSTRAP_SERVERS, SampleFixture.consumerProperties());

            // Act
            SamplePayload deserialized =
                    consumerFactory.getValueDeserializer().deserialize(SampleFixture.SOURCE, jsonWithUnknownField);

            // Assert
            assertThat(deserialized).isEqualTo(SampleFixture.samplePayload(expectedId, expectedMessage));
        }
    }

    @Nested
    @DisplayName("listener container factory")
    class SampleKafkaListenerContainerFactory {

        @Test
        @SuppressWarnings("unchecked")
        @DisplayName("sets shutdown timeout above the blocking bridge timeout for graceful drain")
        void setsShutdownTimeoutAboveBlockTimeout() {
            // Arrange
            SampleConsumerProperties properties = SampleFixture.consumerProperties();
            ConsumerFactory<String, SamplePayload> consumerFactory = mock(ConsumerFactory.class);
            DefaultErrorHandler errorHandler = mock(DefaultErrorHandler.class);

            // Act
            ConcurrentKafkaListenerContainerFactory<String, SamplePayload> factory =
                    config.sampleKafkaListenerContainerFactory(consumerFactory, errorHandler, properties);

            // Assert
            assertThat(factory.getContainerProperties().getShutdownTimeout())
                    .isEqualTo(properties.blockTimeoutMs() + KafkaConsumerConfig.SHUTDOWN_HEADROOM_MS);
        }
    }

    @Nested
    @DisplayName("error handler")
    class ErrorHandler {

        // DefaultErrorHandler exposes no public retry-listener accessor in this Spring Kafka version,
        // so this asserts observable behavior (the retry metric increments) instead.
        @Test
        @SuppressWarnings("unchecked")
        @DisplayName("tags the retried metric with consumer and broker on a retryable failure")
        void tagsRetriedMetricOnRetryableFailure() {
            // Arrange
            SampleConsumerProperties properties = new SampleConsumerProperties(
                    SampleFixture.CONSUMER_ID,
                    SampleFixture.BROKER,
                    SampleFixture.SOURCE,
                    3,
                    SampleFixture.BLOCK_TIMEOUT_MS,
                    "earliest",
                    new SampleConsumerProperties.Retry(3, 0L, 1.0, 0L));
            KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
            SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
            DefaultErrorHandler errorHandler = config.kafkaErrorHandler(kafkaTemplate, meterRegistry, properties);
            ConsumerRecord<Object, Object> record = new ConsumerRecord<>(SampleFixture.SOURCE, 0, 0L, "key", "value");
            Consumer<?, ?> consumer = mock(Consumer.class);
            MessageListenerContainer container = mock(MessageListenerContainer.class);
            RuntimeException failure = new RuntimeException("boom");

            // Act — first call records initial failure (deliveryAttempt=1); second is the first retry.
            errorHandler.handleOne(failure, record, consumer, container);
            errorHandler.handleOne(failure, record, consumer, container);

            // Assert
            assertThat(meterRegistry.counter(
                    MetricNames.MESSAGES_RETRIED,
                    MetricNames.TAG_CONSUMER, SampleFixture.CONSUMER_ID,
                    MetricNames.TAG_BROKER, SampleFixture.BROKER).count()).isEqualTo(1.0);
        }

        @Test
        @SuppressWarnings("unchecked")
        @DisplayName("dead-letters non-retryable failures immediately with triage headers and preserved traceparent")
        void deadLettersNonRetryableFailureWithTriageHeadersAndTraceparent() {
            // Arrange
            String traceHeader = "traceparent";
            String traceValue = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
            KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
            when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
            SimpleMeterRegistry meterRegistry = new SimpleMeterRegistry();
            DefaultErrorHandler errorHandler =
                    config.kafkaErrorHandler(kafkaTemplate, meterRegistry, SampleFixture.consumerProperties());
            ConsumerRecord<Object, Object> record = new ConsumerRecord<>(SampleFixture.SOURCE, 0, 0L, "key", "value");
            record.headers().add(traceHeader, traceValue.getBytes(StandardCharsets.UTF_8));
            Consumer<?, ?> consumer = mock(Consumer.class);
            MessageListenerContainer container = mock(MessageListenerContainer.class);
            Exception failure = new ListenerExecutionFailedException(
                    "listener failed", new NonRetryableProcessingException("invalid message"));
            Instant beforeFailure = Instant.now();

            // Act
            errorHandler.handleOne(failure, record, consumer, container);
            Instant afterFailure = Instant.now();

            // Assert
            assertThat(meterRegistry.counter(
                    MetricNames.MESSAGES_DEAD_LETTER,
                    MetricNames.TAG_CONSUMER, SampleFixture.CONSUMER_ID,
                    MetricNames.TAG_BROKER, SampleFixture.BROKER).count()).isEqualTo(1.0);
            assertThat(meterRegistry.counter(
                    MetricNames.MESSAGES_RETRIED,
                    MetricNames.TAG_CONSUMER, SampleFixture.CONSUMER_ID,
                    MetricNames.TAG_BROKER, SampleFixture.BROKER).count()).isEqualTo(0.0);

            ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
            verify(kafkaTemplate).send(captor.capture());
            ProducerRecord<Object, Object> deadLetterRecord = captor.getValue();
            Headers headers = deadLetterRecord.headers();

            assertThat(deadLetterRecord.topic()).isEqualTo(SampleFixture.DLQ_SOURCE);
            assertThat(readHeader(headers, KafkaConsumerConfig.HEADER_DLQ_ORIGINAL_SOURCE))
                    .isEqualTo(SampleFixture.SOURCE);
            assertThat(readHeader(headers, KafkaConsumerConfig.HEADER_DLQ_CONSUMER_ID))
                    .isEqualTo(SampleFixture.CONSUMER_ID);
            assertThat(readHeader(headers, KafkaConsumerConfig.HEADER_DLQ_ERROR_TYPE))
                    .isEqualTo(NonRetryableProcessingException.class.getSimpleName());
            assertThat(Instant.parse(readHeader(headers, KafkaConsumerConfig.HEADER_DLQ_FAILED_AT)))
                    .isBetween(beforeFailure, afterFailure);
            assertThat(readHeader(headers, traceHeader)).isEqualTo(traceValue);
        }

        @Test
        @SuppressWarnings("unchecked")
        @DisplayName("preserves DeserializationException as dlq.error-type instead of its inner cause")
        void preservesDeserializationExceptionAsDlqErrorType() {
            // Arrange
            SampleConsumerProperties properties = new SampleConsumerProperties(
                    SampleFixture.CONSUMER_ID,
                    SampleFixture.BROKER,
                    SampleFixture.SOURCE,
                    3,
                    SampleFixture.BLOCK_TIMEOUT_MS,
                    "earliest",
                    new SampleConsumerProperties.Retry(0, 0L, 1.0, 0L));
            KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
            when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
            DefaultErrorHandler errorHandler = config.kafkaErrorHandler(kafkaTemplate, new SimpleMeterRegistry(), properties);
            ConsumerRecord<Object, Object> record = new ConsumerRecord<>(SampleFixture.SOURCE, 0, 0L, "key", "value");
            Consumer<?, ?> consumer = mock(Consumer.class);
            MessageListenerContainer container = mock(MessageListenerContainer.class);
            DeserializationException failure = new DeserializationException(
                    "malformed json", new byte[0], false, new IllegalArgumentException("unexpected token"));

            // Act
            errorHandler.handleOne(failure, record, consumer, container);

            // Assert
            ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
            verify(kafkaTemplate).send(captor.capture());
            assertThat(readHeader(captor.getValue().headers(), KafkaConsumerConfig.HEADER_DLQ_ERROR_TYPE))
                    .isEqualTo(DeserializationException.class.getSimpleName());
        }

        @Test
        @SuppressWarnings("unchecked")
        @DisplayName("unwraps nested TimestampedException and ListenerExecutionFailedException for dlq.error-type")
        void unwrapsNestedTimestampedAndListenerWrapperExceptionsForDlqErrorType() {
            // Arrange
            KafkaTemplate<Object, Object> kafkaTemplate = mock(KafkaTemplate.class);
            when(kafkaTemplate.send(any(ProducerRecord.class))).thenReturn(CompletableFuture.completedFuture(null));
            DefaultErrorHandler errorHandler =
                    config.kafkaErrorHandler(kafkaTemplate, new SimpleMeterRegistry(), SampleFixture.consumerProperties());
            ConsumerRecord<Object, Object> record = new ConsumerRecord<>(SampleFixture.SOURCE, 0, 0L, "key", "value");
            Consumer<?, ?> consumer = mock(Consumer.class);
            MessageListenerContainer container = mock(MessageListenerContainer.class);
            Exception failure = new TimestampedException(new ListenerExecutionFailedException(
                    "listener failed", new NonRetryableProcessingException("invalid message")));

            // Act
            errorHandler.handleOne(failure, record, consumer, container);

            // Assert
            ArgumentCaptor<ProducerRecord<Object, Object>> captor = ArgumentCaptor.forClass(ProducerRecord.class);
            verify(kafkaTemplate).send(captor.capture());
            assertThat(readHeader(captor.getValue().headers(), KafkaConsumerConfig.HEADER_DLQ_ERROR_TYPE))
                    .isEqualTo(NonRetryableProcessingException.class.getSimpleName());
        }
    }

    private static String readHeader(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        assertThat(header).as("header %s", name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
