package com.template.batchconsumer.observability;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.template.batchconsumer.application.logging.CanonicalLogFormatter;
import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.port.in.MessageProcessor;
import com.template.batchconsumer.application.port.out.ConsumerLifecycleControlPort;
import com.template.batchconsumer.application.service.ConsumerOrchestrationService;
import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import com.template.batchconsumer.domain.exception.RetryableProcessingException;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;
import com.template.batchconsumer.fixture.SampleFixture;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.when;

@DisplayName("Observability contract")
class ObservabilityContractTest {
    private static final String SENSITIVE_PAYLOAD_VALUE = "SENSITIVE_PAYLOAD_VALUE";
    private static final String SECRET_HEADER_KEY = "Authorization";
    private static final String SECRET_HEADER_VALUE = "Bearer secret-token-value";
    private static final String ATTR_PARTITION_KEY = "partition";
    private static final String ATTR_PARTITION_VALUE = "2";
    private static final String ROUTING_KEY = "order-42";

    private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();

    private MessageProcessor<String> messageProcessor;
    private SimpleMeterRegistry meterRegistry;
    private ConsumerOrchestrationService<String> service;
    private Logger orchestrationLogger;
    private ListAppender<ILoggingEvent> logAppender;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        messageProcessor = Mockito.mock(MessageProcessor.class);
        ConsumerLifecycleControlPort lifecycleControlPort = Mockito.mock(ConsumerLifecycleControlPort.class);
        meterRegistry = new SimpleMeterRegistry();
        service = new ConsumerOrchestrationService<>(
                SampleFixture.CONSUMER_ID, SampleFixture.BROKER, messageProcessor, meterRegistry, lifecycleControlPort);
        orchestrationLogger = (Logger) LoggerFactory.getLogger(ConsumerOrchestrationService.class);
        logAppender = new ListAppender<>();
        logAppender.start();
        orchestrationLogger.addAppender(logAppender);
    }

    @AfterEach
    void tearDown() {
        orchestrationLogger.detachAppender(logAppender);
        logAppender.stop();
    }

    private MessageEnvelope<String> envelope(
            String messageId,
            String routingKey,
            Map<String, String> headers,
            Map<String, String> attributes,
            String payload) {
        return new MessageEnvelope<>(
                messageId,
                SampleFixture.CONSUMER_ID,
                SampleFixture.SOURCE,
                routingKey,
                headers,
                attributes,
                Instant.EPOCH,
                payload);
    }

    @Nested
    @DisplayName("metric tag cardinality")
    class MetricTagCardinality {
        @Test
        @DisplayName("emitted meters only use allowed low-cardinality tags across all outcomes")
        void emittedMetersOnlyUseAllowedTags() {
            MessageEnvelope<String> successEnvelope = envelope("m-1", ROUTING_KEY, Map.of(), Map.of(), "ok");
            MessageEnvelope<String> retryableEnvelope = envelope("m-2", ROUTING_KEY, Map.of(), Map.of(), "retry");
            MessageEnvelope<String> fatalEnvelope = envelope("m-3", ROUTING_KEY, Map.of(), Map.of(), "fatal");
            when(messageProcessor.process(successEnvelope)).thenReturn(Mono.just(ProcessingOutcome.SUCCESS));
            when(messageProcessor.process(retryableEnvelope))
                    .thenReturn(Mono.error(new RetryableProcessingException("transient")));
            when(messageProcessor.process(fatalEnvelope))
                    .thenReturn(Mono.error(new NonRetryableProcessingException("permanent")));

            StepVerifier.create(service.consume(successEnvelope))
                    .expectNext(ProcessingOutcome.SUCCESS)
                    .verifyComplete();
            StepVerifier.create(service.consume(retryableEnvelope))
                    .expectError(RetryableProcessingException.class)
                    .verify();
            StepVerifier.create(service.consume(fatalEnvelope))
                    .expectError(NonRetryableProcessingException.class)
                    .verify();

            List<Meter> meters = meterRegistry.getMeters();
            assertThat(meters).isNotEmpty();
            for (Meter meter : meters) {
                List<String> tagKeys = meter.getId().getTags().stream()
                        .map(Tag::getKey)
                        .toList();
                assertThat(tagKeys).allMatch(MetricNames.ALLOWED_TAGS::contains);
            }
        }
    }

    @Nested
    @DisplayName("canonical log line contract")
    class CanonicalLogLineContract {
        @Test
        @DisplayName("success emits one INFO canonical JSON line with required camelCase fields and attributes")
        void successEmitsInfoCanonicalLogLine() {
            String messageId = "m-success";
            Map<String, String> attributes = Map.of(ATTR_PARTITION_KEY, ATTR_PARTITION_VALUE);
            MessageEnvelope<String> envelope = envelope(messageId, ROUTING_KEY, Map.of(), attributes, "ok");
            when(messageProcessor.process(envelope)).thenReturn(Mono.just(ProcessingOutcome.SUCCESS));

            StepVerifier.create(service.consume(envelope))
                    .expectNext(ProcessingOutcome.SUCCESS)
                    .verifyComplete();

            assertThat(logAppender.list).hasSize(1);
            ILoggingEvent event = logAppender.list.get(0);
            assertThat(event.getLevel()).isEqualTo(Level.INFO);

            JsonNode json = JSON_MAPPER.readTree(event.getFormattedMessage());
            assertThat(json.get(CanonicalLogFormatter.FIELD_CANONICAL).asBoolean()).isTrue();
            assertThat(json.get(CanonicalLogFormatter.FIELD_CONSUMER_ID).asString()).isEqualTo(SampleFixture.CONSUMER_ID);
            assertThat(json.get(CanonicalLogFormatter.FIELD_BROKER).asString()).isEqualTo(SampleFixture.BROKER);
            assertThat(json.get(CanonicalLogFormatter.FIELD_SOURCE).asString()).isEqualTo(SampleFixture.SOURCE);
            assertThat(json.get(CanonicalLogFormatter.FIELD_MESSAGE_ID).asString()).isEqualTo(messageId);
            assertThat(json.get(CanonicalLogFormatter.FIELD_ROUTING_KEY).asString()).isEqualTo(ROUTING_KEY);
            assertThat(json.get(CanonicalLogFormatter.FIELD_OUTCOME).asString()).isEqualTo(ProcessingOutcome.SUCCESS.name());
            assertThat(json.get(CanonicalLogFormatter.FIELD_DURATION_MS).asLong()).isGreaterThanOrEqualTo(0L);
            assertThat(json.has(CanonicalLogFormatter.FIELD_ERROR_TYPE)).isFalse();
            assertThat(json.has(CanonicalLogFormatter.FIELD_ERROR_MESSAGE)).isFalse();
            assertThat(json.get(CanonicalLogFormatter.FIELD_ATTRS).get(ATTR_PARTITION_KEY).asString())
                    .isEqualTo(ATTR_PARTITION_VALUE);
        }

        @Test
        @DisplayName("retryable failure emits one WARN canonical JSON line with error details")
        void retryableFailureEmitsWarnCanonicalLogLine() {
            String messageId = "m-retryable";
            String errorMessage = "downstream unavailable";
            RetryableProcessingException failure = new RetryableProcessingException(errorMessage);
            MessageEnvelope<String> envelope = envelope(messageId, null, Map.of(), Map.of(), "ok");
            when(messageProcessor.process(envelope)).thenReturn(Mono.error(failure));

            StepVerifier.create(service.consume(envelope))
                    .expectErrorMatches(error -> error == failure)
                    .verify();

            assertThat(logAppender.list).hasSize(1);
            ILoggingEvent event = logAppender.list.get(0);
            assertThat(event.getLevel()).isEqualTo(Level.WARN);

            JsonNode json = JSON_MAPPER.readTree(event.getFormattedMessage());
            assertThat(json.get(CanonicalLogFormatter.FIELD_CANONICAL).asBoolean()).isTrue();
            assertThat(json.get(CanonicalLogFormatter.FIELD_OUTCOME).asString())
                    .isEqualTo(ProcessingOutcome.RETRYABLE_FAILURE.name());
            assertThat(json.get(CanonicalLogFormatter.FIELD_ERROR_TYPE).asString())
                    .isEqualTo(failure.getClass().getSimpleName());
            assertThat(json.get(CanonicalLogFormatter.FIELD_ERROR_MESSAGE).asString()).isEqualTo(errorMessage);
            assertThat(json.has(CanonicalLogFormatter.FIELD_ROUTING_KEY)).isFalse();
            assertThat(json.has(CanonicalLogFormatter.FIELD_ATTRS)).isFalse();
        }

        @Test
        @DisplayName("non-retryable failure emits one ERROR canonical JSON line with error details")
        void nonRetryableFailureEmitsErrorCanonicalLogLine() {
            String messageId = "m-fatal";
            String errorMessage = "schema violation";
            NonRetryableProcessingException failure = new NonRetryableProcessingException(errorMessage);
            MessageEnvelope<String> envelope = envelope(messageId, ROUTING_KEY, Map.of(), Map.of(), "ok");
            when(messageProcessor.process(envelope)).thenReturn(Mono.error(failure));

            StepVerifier.create(service.consume(envelope))
                    .expectErrorMatches(error -> error == failure)
                    .verify();

            assertThat(logAppender.list).hasSize(1);
            ILoggingEvent event = logAppender.list.get(0);
            assertThat(event.getLevel()).isEqualTo(Level.ERROR);

            JsonNode json = JSON_MAPPER.readTree(event.getFormattedMessage());
            assertThat(json.get(CanonicalLogFormatter.FIELD_CANONICAL).asBoolean()).isTrue();
            assertThat(json.get(CanonicalLogFormatter.FIELD_OUTCOME).asString())
                    .isEqualTo(ProcessingOutcome.NON_RETRYABLE_FAILURE.name());
            assertThat(json.get(CanonicalLogFormatter.FIELD_ERROR_TYPE).asString())
                    .isEqualTo(failure.getClass().getSimpleName());
            assertThat(json.get(CanonicalLogFormatter.FIELD_ERROR_MESSAGE).asString()).isEqualTo(errorMessage);
        }

        @Test
        @DisplayName("failure with null error message emits an empty errorMessage string")
        void nullErrorMessageRendersAsEmptyString() {
            NonRetryableProcessingException failure = new NonRetryableProcessingException(null);
            MessageEnvelope<String> envelope = envelope("m-null-msg", ROUTING_KEY, Map.of(), Map.of(), "ok");
            when(messageProcessor.process(envelope)).thenReturn(Mono.error(failure));

            StepVerifier.create(service.consume(envelope))
                    .expectErrorMatches(error -> error == failure)
                    .verify();

            assertThat(logAppender.list).hasSize(1);
            JsonNode json = JSON_MAPPER.readTree(logAppender.list.get(0).getFormattedMessage());
            assertThat(json.get(CanonicalLogFormatter.FIELD_ERROR_MESSAGE).asString()).isEmpty();
        }

        @Test
        @DisplayName("anonymous exception falls back to binary class name for errorType")
        void anonymousExceptionFallsBackToClassName() {
            RuntimeException failure = new RuntimeException("anonymous failure") {
            };
            MessageEnvelope<String> envelope = envelope("m-anon", ROUTING_KEY, Map.of(), Map.of(), "ok");
            when(messageProcessor.process(envelope)).thenReturn(Mono.error(failure));

            StepVerifier.create(service.consume(envelope))
                    .expectErrorMatches(error -> error == failure)
                    .verify();

            assertThat(logAppender.list).hasSize(1);
            JsonNode json = JSON_MAPPER.readTree(logAppender.list.get(0).getFormattedMessage());
            assertThat(json.get(CanonicalLogFormatter.FIELD_ERROR_TYPE).asString())
                    .isEqualTo(failure.getClass().getName());
        }

        @Test
        @DisplayName("canonical log line never includes raw payload or headers")
        void canonicalLogLineExcludesPayloadAndHeaders() {
            Map<String, String> headers = Map.of(SECRET_HEADER_KEY, SECRET_HEADER_VALUE);
            MessageEnvelope<String> envelope = envelope("m-secret", ROUTING_KEY, headers, Map.of(), SENSITIVE_PAYLOAD_VALUE);
            when(messageProcessor.process(envelope)).thenReturn(Mono.just(ProcessingOutcome.SUCCESS));

            StepVerifier.create(service.consume(envelope))
                    .expectNext(ProcessingOutcome.SUCCESS)
                    .verifyComplete();

            assertThat(logAppender.list).hasSize(1);
            String formatted = logAppender.list.get(0).getFormattedMessage();
            assertThat(formatted)
                    .doesNotContain(SENSITIVE_PAYLOAD_VALUE)
                    .doesNotContain(SECRET_HEADER_KEY)
                    .doesNotContain(SECRET_HEADER_VALUE);
        }

        @Test
        @DisplayName("special characters in errorMessage are escaped as valid JSON")
        void specialCharactersInErrorMessageAreEscaped() {
            String rawErrorMessage = "line1\"quote\\slash\nline2\r\ttab\b\f\u0001end";
            RetryableProcessingException failure = new RetryableProcessingException(rawErrorMessage);
            MessageEnvelope<String> envelope = envelope("m-escape", ROUTING_KEY, Map.of(), Map.of(), "ok");
            when(messageProcessor.process(envelope)).thenReturn(Mono.error(failure));

            StepVerifier.create(service.consume(envelope))
                    .expectErrorMatches(error -> error == failure)
                    .verify();

            assertThat(logAppender.list).hasSize(1);
            String formatted = logAppender.list.get(0).getFormattedMessage();
            assertThat(formatted).doesNotContain("\n").doesNotContain("\r").doesNotContain("\t").doesNotContain("\u0001");

            JsonNode json = JSON_MAPPER.readTree(formatted);
            assertThat(json.get(CanonicalLogFormatter.FIELD_ERROR_MESSAGE).asString()).isEqualTo(rawErrorMessage);
        }
    }
}
