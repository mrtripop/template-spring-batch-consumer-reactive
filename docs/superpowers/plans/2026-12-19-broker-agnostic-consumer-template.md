# Broker-Agnostic Consumer Template Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Refactor the existing Spring Boot reference repository to conform 100% to the language-agnostic `template-batch-consumer` blueprint — including a broker-neutral `MessageEnvelope`, broker-tagged metrics, Canonical Log Lines, production resilience defaults (Tolerant Reader, DLQ triage headers, graceful shutdown), computational guardrails (ArchUnit, Observability Contract, Conventional Commit check), sample-based scaffolding (`scripts/scaffold-consumer.sh`), secrets hygiene, and AI-agent playbooks.

**Architecture:** Single-module Hexagonal (`domain` / `application` / `adapter.in` / `adapter.out` / `config`) where core/domain has zero framework or broker SDK imports. `ConsumerOrchestrationService` owns broker-tagged golden metrics and emits exactly one `camelCase` Canonical Log Line per message attempt; `SampleKafkaListenerAdapter` and `KafkaConsumerConfig` own Kafka-specific mapping, Tolerant Reader deserialization, `dlq.*` headers, and native retry/DLQ execution.

**Tech Stack:** Java 21, Spring Boot 4.1.1, Spring Kafka, Project Reactor, Micrometer, SLF4J/Logback, OpenTelemetry, ArchUnit 1.5.0, BlockHound, JUnit 5, Testcontainers, Bash.

---

## File Structure Map

**Modified files:**
- `src/main/java/com/template/batchconsumer/domain/model/MessageEnvelope.java` — Broker-neutral immutable record (`messageId`, `consumerId`, `source`, `routingKey`, `headers`, `attributes`, `receivedAt`, `payload`).
- `src/main/java/com/template/batchconsumer/application/metrics/MetricNames.java` — Rename `MESSAGES_DLT` -> `MESSAGES_DEAD_LETTER` (`consumer.messages.dead_letter`), add `TAG_BROKER` (`broker`).
- `src/main/java/com/template/batchconsumer/application/sample/SampleMessageProcessor.java` — Remove direct `LoggerFactory` usage (Canonical Log Line owned by orchestration).
- `src/main/java/com/template/batchconsumer/application/service/ConsumerOrchestrationService.java` — Accept `brokerName`, emit `broker`-tagged metrics, emit exactly 1 Canonical Log Line per attempt.
- `src/main/java/com/template/batchconsumer/adapter/in/kafka/SampleKafkaListenerAdapter.java` — Build broker-neutral `MessageEnvelope` with `kafka.partition`/`kafka.offset` in `attributes` and sensitive header redaction.
- `src/main/java/com/template/batchconsumer/config/SampleConsumerProperties.java` — Add `broker` (default `"kafka"`) and `source` (replacing `topic`).
- `src/main/java/com/template/batchconsumer/config/ApplicationConfig.java` — Wire `broker` into `ConsumerOrchestrationService`.
- `src/main/java/com/template/batchconsumer/config/KafkaConsumerConfig.java` — Tag `retried`/`dead_letter` metrics with `broker`, configure Tolerant Reader Jackson deserializer, attach `dlq.*` triage headers in `DeadLetterPublishingRecoverer`.
- `src/main/resources/application.yml` — Add `server.shutdown: graceful`, `spring.lifecycle.timeout-per-shutdown-phase: 25s`, `consumer.sample.broker`, `consumer.sample.source`.
- `.gitignore` — Ignore `.env` and local secret files (`*.pem`, `*.key`, `*.jks`, `*.p12`).
- `README.md`, `CLAUDE.md` — Align with `template-batch-consumer` blueprint, Gitflow/Conventional Commits, secrets hygiene, and `AGENTS.md`.
- Existing test files updated to match the broker-neutral `MessageEnvelope`, `MetricNames`, and `SampleConsumerProperties`.

**Created files:**
- `src/main/java/com/template/batchconsumer/application/logging/CanonicalLogFormatter.java` — Formats 1 `camelCase` JSON Canonical Log Line per delivery attempt with zero raw payload or secrets.
- `src/test/java/com/template/batchconsumer/architecture/BusinessLogicConventionsTest.java` — ArchUnit rules for `MessageProcessor` location, no `LoggerFactory`, no `MessageEnvelope.attributes()` outside orchestration/logging, immutable `domain.model`.
- `src/test/java/com/template/batchconsumer/observability/ObservabilityContractTest.java` — Enforces allowed low-cardinality metric tags (`consumer`, `broker`, `outcome`) and exactly 1 Canonical Log Line per attempt with required fields and no raw payload/secrets.
- `scripts/validate-commit-msg.sh` & `.githooks/commit-msg` — Zero-dependency Conventional Commits validator.
- `src/test/java/com/template/batchconsumer/tooling/CommitMessageConventionTest.java` — JUnit test verifying `scripts/validate-commit-msg.sh`.
- `scripts/scaffold-consumer.sh` — Sample-based scaffolding script copying & renaming from `sample/`.
- `src/test/java/com/template/batchconsumer/tooling/ScaffoldConsumerScriptTest.java` — JUnit smoke test verifying `scripts/scaffold-consumer.sh` generates clean files with zero leftover `Sample` references.
- `.env.example` — Non-secret placeholder environment variables for local broker credentials.
- `AGENTS.md` — Cross-agent entrypoint (naming conventions, Gitflow, Conventional Commits, invariants, verification gate).
- `docs/agent-guides/add-business-logic.md` — Step-by-step agent playbook for adding a consumer feature slice.
- `docs/agent-guides/swap-broker-adapter.md` — Step-by-step agent playbook for swapping/adding a broker adapter (Kafka -> RabbitMQ / SQS) + ETL/bulk opt-in checklist.

---

### Task 1: Broker-Neutral `MessageEnvelope<T>` and Clean `SampleMessageProcessor`

**Files:**
- Modify: `src/main/java/com/template/batchconsumer/domain/model/MessageEnvelope.java`
- Modify: `src/main/java/com/template/batchconsumer/application/sample/SampleMessageProcessor.java`
- Modify: `src/test/java/com/template/batchconsumer/domain/model/MessageEnvelopeTest.java`
- Modify: `src/test/java/com/template/batchconsumer/fixture/SampleFixture.java`
- Modify: `src/test/java/com/template/batchconsumer/application/sample/SampleMessageProcessorTest.java`

- [ ] **Step 1: Update `MessageEnvelopeTest` to assert the new broker-neutral contract**

```java
package com.template.batchconsumer.domain.model;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("MessageEnvelope")
class MessageEnvelopeTest {

    @Nested
    @DisplayName("when constructed with valid broker-neutral fields")
    class ValidConstruction {

        @Test
        @DisplayName("preserves all fields and defensively copies headers and attributes")
        void preservesAllFieldsAndDefensivelyCopiesMaps() {
            // Arrange
            Instant receivedAt = Instant.parse("2026-12-19T08:15:00Z");
            Map<String, String> headers = new HashMap<>(Map.of("traceparent", "00-abc-def-01"));
            Map<String, String> attributes = new HashMap<>(Map.of("kafka.partition", "2", "kafka.offset", "42"));

            // Act
            MessageEnvelope<String> envelope = new MessageEnvelope<>(
                    "msg-1",
                    "sample-consumer",
                    "sample-events",
                    "order-123",
                    headers,
                    attributes,
                    receivedAt,
                    "hello");
            headers.put("mutated", "yes");
            attributes.put("mutated", "yes");

            // Assert
            assertThat(envelope.messageId()).isEqualTo("msg-1");
            assertThat(envelope.consumerId()).isEqualTo("sample-consumer");
            assertThat(envelope.source()).isEqualTo("sample-events");
            assertThat(envelope.routingKey()).isEqualTo("order-123");
            assertThat(envelope.headers()).containsExactlyEntriesOf(Map.of("traceparent", "00-abc-def-01"));
            assertThat(envelope.attributes()).containsExactlyEntriesOf(Map.of("kafka.partition", "2", "kafka.offset", "42"));
            assertThat(envelope.receivedAt()).isEqualTo(receivedAt);
            assertThat(envelope.payload()).isEqualTo("hello");
        }

        @Test
        @DisplayName("defaults null headers and attributes to empty immutable maps")
        void defaultsNullMapsToEmpty() {
            // Arrange & Act
            MessageEnvelope<String> envelope = new MessageEnvelope<>(
                    "msg-1", "sample-consumer", "sample-events", null, null, null, Instant.EPOCH, "hello");

            // Assert
            assertThat(envelope.headers()).isEmpty();
            assertThat(envelope.attributes()).isEmpty();
            assertThat(envelope.routingKey()).isNull();
        }
    }

    @Nested
    @DisplayName("when constructed with missing required fields")
    class InvalidConstruction {

        @Test
        @DisplayName("rejects blank messageId, consumerId, source, or null receivedAt/payload")
        void rejectsMissingRequiredFields() {
            // Arrange
            Instant now = Instant.now();

            // Act & Assert
            assertThatThrownBy(() -> new MessageEnvelope<>(" ", "c", "s", null, Map.of(), Map.of(), now, "p"))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>("m", " ", "s", null, Map.of(), Map.of(), now, "p"))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>("m", "c", " ", null, Map.of(), Map.of(), now, "p"))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>("m", "c", "s", null, Map.of(), Map.of(), null, "p"))
                    .isInstanceOf(NullPointerException.class);
            assertThatThrownBy(() -> new MessageEnvelope<>("m", "c", "s", null, Map.of(), Map.of(), now, null))
                    .isInstanceOf(NullPointerException.class);
        }
    }
}
```

- [ ] **Step 2: Run `MessageEnvelopeTest` to verify it fails to compile against the old signature**

Run: `./mvnw test -Dtest=MessageEnvelopeTest`
Expected: FAIL (constructor signature mismatch).

- [ ] **Step 3: Refactor `MessageEnvelope.java` to the broker-neutral record**

```java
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
```

- [ ] **Step 4: Remove direct `LoggerFactory` from `SampleMessageProcessor.java`**

```java
package com.template.batchconsumer.application.sample;

import com.template.batchconsumer.application.port.in.MessageProcessor;
import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import com.template.batchconsumer.domain.exception.RetryableProcessingException;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;
import reactor.core.publisher.Mono;

/**
 * Living example implementation of {@link MessageProcessor} — also serves as the source for
 * {@code scripts/scaffold-consumer.sh}. Replace or delete when adopting this template.
 */
public class SampleMessageProcessor implements MessageProcessor<SamplePayload> {

    public static final String RETRYABLE_TRIGGER = "FAIL_RETRYABLE";
    public static final String NON_RETRYABLE_TRIGGER = "FAIL_FATAL";

    @Override
    public Mono<ProcessingOutcome> process(MessageEnvelope<SamplePayload> envelope) {
        String message = envelope.payload().message();
        if (RETRYABLE_TRIGGER.equals(message)) {
            return Mono.error(new RetryableProcessingException(
                    "simulated transient failure for id=" + envelope.payload().id()));
        }
        if (NON_RETRYABLE_TRIGGER.equals(message)) {
            return Mono.error(new NonRetryableProcessingException(
                    "simulated fatal failure for id=" + envelope.payload().id()));
        }
        return Mono.just(ProcessingOutcome.SUCCESS);
    }
}
```

- [ ] **Step 5: Add `envelope(...)` helper to `SampleFixture.java` and update `SampleMessageProcessorTest.java`**

In `SampleFixture.java`, add broker-neutral constants (`BROKER = "kafka"`, `SOURCE = "sample-events"`, `DLQ_SOURCE = "sample-events-dlt"`) and `envelope(String routingKey, SamplePayload payload)` returning a `MessageEnvelope<SamplePayload>`. Update `SampleMessageProcessorTest.java` to build envelopes via `SampleFixture.envelope(...)`.

- [ ] **Step 6: Run `MessageEnvelopeTest` and `SampleMessageProcessorTest`**

Run: `./mvnw test -Dtest=MessageEnvelopeTest,SampleMessageProcessorTest`
Expected: PASS (note: other test files using old `MessageEnvelope` constructor will be updated in Tasks 2–3 before full suite run).

- [ ] **Step 7: Commit**

```bash
git add src/main/java/com/template/batchconsumer/domain/model/MessageEnvelope.java \
        src/main/java/com/template/batchconsumer/application/sample/SampleMessageProcessor.java \
        src/test/java/com/template/batchconsumer/domain/model/MessageEnvelopeTest.java \
        src/test/java/com/template/batchconsumer/fixture/SampleFixture.java \
        src/test/java/com/template/batchconsumer/application/sample/SampleMessageProcessorTest.java
git commit -m "refactor(domain): make MessageEnvelope broker-neutral and remove processor logger"
```

---

### Task 2: Broker-Neutral Metrics & Canonical Log Line in `ConsumerOrchestrationService`

**Files:**
- Modify: `src/main/java/com/template/batchconsumer/application/metrics/MetricNames.java`
- Create: `src/main/java/com/template/batchconsumer/application/logging/CanonicalLogFormatter.java`
- Modify: `src/main/java/com/template/batchconsumer/application/service/ConsumerOrchestrationService.java`
- Modify: `src/test/java/com/template/batchconsumer/application/service/ConsumerOrchestrationServiceTest.java`
- Create: `src/test/java/com/template/batchconsumer/observability/ObservabilityContractTest.java`

- [ ] **Step 1: Update `MetricNames.java` with broker-neutral `dead_letter` and `broker` tag**

```java
package com.template.batchconsumer.application.metrics;

import java.util.Set;

/** Shared metric and low-cardinality tag names, referenced by production code and contract tests. */
public final class MetricNames {

    public static final String MESSAGES_PROCESSED = "consumer.messages.processed";
    public static final String PROCESSING_DURATION = "consumer.processing.duration";
    public static final String MESSAGES_RETRIED = "consumer.messages.retried";
    public static final String MESSAGES_DEAD_LETTER = "consumer.messages.dead_letter";

    public static final String TAG_CONSUMER = "consumer";
    public static final String TAG_BROKER = "broker";
    public static final String TAG_OUTCOME = "outcome";

    public static final Set<String> ALLOWED_TAGS = Set.of(TAG_CONSUMER, TAG_BROKER, TAG_OUTCOME);

    private MetricNames() {
    }
}
```

- [ ] **Step 2: Create `CanonicalLogFormatter.java`**

```java
package com.template.batchconsumer.application.logging;

import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.stream.Collectors;

/**
 * Formats one wide camelCase JSON Canonical Log Line per message delivery attempt.
 * Never includes raw payload or credential values.
 */
public final class CanonicalLogFormatter {

    private CanonicalLogFormatter() {
    }

    public static String format(
            String broker,
            MessageEnvelope<?> envelope,
            ProcessingOutcome outcome,
            long durationMs,
            Throwable error) {
        Map<String, Object> fields = new LinkedHashMap<>();
        fields.put("canonical", true);
        fields.put("consumerId", envelope.consumerId());
        fields.put("broker", broker);
        fields.put("source", envelope.source());
        fields.put("messageId", envelope.messageId());
        if (envelope.routingKey() != null) {
            fields.put("routingKey", envelope.routingKey());
        }
        fields.put("outcome", outcome.name());
        fields.put("durationMs", durationMs);
        if (error != null) {
            fields.put("errorType", error.getClass().getSimpleName());
            fields.put("errorMessage", error.getMessage() == null ? "" : error.getMessage());
        }
        if (!envelope.attributes().isEmpty()) {
            fields.put("attrs", envelope.attributes());
        }
        return toJsonObject(fields);
    }

    private static String toJsonObject(Map<String, ?> map) {
        return map.entrySet().stream()
                .map(entry -> "\"" + escape(entry.getKey()) + "\":" + toJsonValue(entry.getValue()))
                .collect(Collectors.joining(",", "{", "}"));
    }

    @SuppressWarnings("unchecked")
    private static String toJsonValue(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof Boolean || value instanceof Number) {
            return value.toString();
        }
        if (value instanceof Map<?, ?> nested) {
            return toJsonObject((Map<String, ?>) nested);
        }
        return "\"" + escape(value.toString()) + "\"";
    }

    private static String escape(String raw) {
        return raw.replace("\\", "\\\\")
                .replace("\"", "\\\"")
                .replace("\n", "\\n")
                .replace("\r", "\\r");
    }
}
```

- [ ] **Step 3: Update `ConsumerOrchestrationService.java` to tag metrics with `broker` and emit 1 Canonical Log Line per attempt**

```java
package com.template.batchconsumer.application.service;

import com.template.batchconsumer.application.logging.CanonicalLogFormatter;
import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.port.in.ConsumeMessageUseCase;
import com.template.batchconsumer.application.port.in.ConsumerLifecycleUseCase;
import com.template.batchconsumer.application.port.in.MessageProcessor;
import com.template.batchconsumer.application.port.out.ConsumerLifecycleControlPort;
import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import com.template.batchconsumer.domain.model.ConsumerStatus;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.TimeUnit;

public class ConsumerOrchestrationService<T> implements ConsumeMessageUseCase<T>, ConsumerLifecycleUseCase {

    private static final Logger log = LoggerFactory.getLogger(ConsumerOrchestrationService.class);

    private final String consumerId;
    private final String broker;
    private final MessageProcessor<T> messageProcessor;
    private final MeterRegistry meterRegistry;
    private final ConsumerLifecycleControlPort lifecycleControlPort;

    public ConsumerOrchestrationService(
            String consumerId,
            String broker,
            MessageProcessor<T> messageProcessor,
            MeterRegistry meterRegistry,
            ConsumerLifecycleControlPort lifecycleControlPort) {
        this.consumerId = consumerId;
        this.broker = broker;
        this.messageProcessor = messageProcessor;
        this.meterRegistry = meterRegistry;
        this.lifecycleControlPort = lifecycleControlPort;
    }

    @Override
    public Mono<ProcessingOutcome> consume(MessageEnvelope<T> envelope) {
        Timer.Sample sample = Timer.start(meterRegistry);
        return messageProcessor.process(envelope)
                .doOnNext(outcome -> recordOutcome(envelope, outcome, null, sample))
                .doOnError(error -> {
                    ProcessingOutcome outcome = error instanceof NonRetryableProcessingException
                            ? ProcessingOutcome.NON_RETRYABLE_FAILURE
                            : ProcessingOutcome.RETRYABLE_FAILURE;
                    recordOutcome(envelope, outcome, error, sample);
                });
    }

    private void recordOutcome(
            MessageEnvelope<T> envelope,
            ProcessingOutcome outcome,
            Throwable error,
            Timer.Sample sample) {
        meterRegistry.counter(
                MetricNames.MESSAGES_PROCESSED,
                MetricNames.TAG_CONSUMER, consumerId,
                MetricNames.TAG_BROKER, broker,
                MetricNames.TAG_OUTCOME, outcome.name())
                .increment();
        long durationNanos = sample.stop(meterRegistry.timer(
                MetricNames.PROCESSING_DURATION,
                MetricNames.TAG_CONSUMER, consumerId,
                MetricNames.TAG_BROKER, broker));
        long durationMs = TimeUnit.NANOSECONDS.toMillis(durationNanos);

        String line = CanonicalLogFormatter.format(broker, envelope, outcome, durationMs, error);
        switch (outcome) {
            case SUCCESS -> log.info("{}", line);
            case RETRYABLE_FAILURE -> log.warn("{}", line);
            case NON_RETRYABLE_FAILURE -> log.error("{}", line);
        }
    }

    @Override
    public void start(String targetConsumerId) {
        lifecycleControlPort.start(targetConsumerId);
    }

    @Override
    public void stop(String targetConsumerId) {
        lifecycleControlPort.stop(targetConsumerId);
    }

    @Override
    public void pause(String targetConsumerId) {
        lifecycleControlPort.pause(targetConsumerId);
    }

    @Override
    public void resume(String targetConsumerId) {
        lifecycleControlPort.resume(targetConsumerId);
    }

    @Override
    public ConsumerStatus status(String targetConsumerId) {
        return lifecycleControlPort.status(targetConsumerId);
    }

    @Override
    public List<ConsumerStatus> statuses() {
        return lifecycleControlPort.statuses();
    }
}
```

- [ ] **Step 4: Write `ObservabilityContractTest.java` and update `ConsumerOrchestrationServiceTest.java`**

`ObservabilityContractTest` attaches a Logback `ListAppender<ILoggingEvent>` to `ConsumerOrchestrationService` and verifies:
1. All emitted meters use only tags in `MetricNames.ALLOWED_TAGS` (`consumer`, `broker`, `outcome`) — no high-cardinality tags.
2. Each `consume(...)` attempt emits **exactly 1 Canonical Log Line** at the right level (`INFO` for `SUCCESS`, `WARN` for `RETRYABLE_FAILURE`, `ERROR` for `NON_RETRYABLE_FAILURE`).
3. Required `camelCase` JSON fields (`"canonical":true`, `"consumerId"`, `"broker"`, `"source"`, `"messageId"`, `"outcome"`, `"durationMs"`) are present and the raw payload string (`"SENSITIVE_PAYLOAD_VALUE"`) does **not** appear in the log line.

- [ ] **Step 5: Run `ConsumerOrchestrationServiceTest` and `ObservabilityContractTest`**

Run: `./mvnw test -Dtest=ConsumerOrchestrationServiceTest,ObservabilityContractTest`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/template/batchconsumer/application/metrics/MetricNames.java \
        src/main/java/com/template/batchconsumer/application/logging/CanonicalLogFormatter.java \
        src/main/java/com/template/batchconsumer/application/service/ConsumerOrchestrationService.java \
        src/test/java/com/template/batchconsumer/application/service/ConsumerOrchestrationServiceTest.java \
        src/test/java/com/template/batchconsumer/observability/ObservabilityContractTest.java
git commit -m "feat(observability): add broker-tagged metrics and canonical log line"
```

---

### Task 3: Kafka Sample Adapter, Tolerant Reader, DLQ Triage Headers & Graceful Shutdown

**Files:**
- Modify: `src/main/java/com/template/batchconsumer/config/SampleConsumerProperties.java`
- Modify: `src/main/resources/application.yml`
- Modify: `src/main/java/com/template/batchconsumer/adapter/in/kafka/SampleKafkaListenerAdapter.java`
- Modify: `src/main/java/com/template/batchconsumer/config/ApplicationConfig.java`
- Modify: `src/main/java/com/template/batchconsumer/config/KafkaConsumerConfig.java`
- Modify: `src/test/java/com/template/batchconsumer/adapter/in/kafka/SampleKafkaListenerAdapterTest.java`
- Modify: `src/test/java/com/template/batchconsumer/config/KafkaConsumerConfigTest.java`
- Modify: `src/test/java/com/template/batchconsumer/architecture/BlockHoundGuardTest.java`
- Modify: `src/test/java/com/template/batchconsumer/observability/OtelContextPropagationTest.java`

- [ ] **Step 1: Update `SampleConsumerProperties.java` and `application.yml`**

Add `broker` (`@DefaultValue("kafka") String broker`) and `source` (replacing `topic`) in `SampleConsumerProperties`. Update `application.yml` to configure:
```yaml
server:
  shutdown: graceful

spring:
  application:
    name: template-batch-consumer
  lifecycle:
    timeout-per-shutdown-phase: 25s
  kafka:
    bootstrap-servers: ${KAFKA_BOOTSTRAP_SERVERS:localhost:9092}

consumer:
  sample:
    id: sample-consumer
    broker: kafka
    source: sample-events
    concurrency: 3
    block-timeout-ms: 30000
    auto-offset-reset: earliest
    retry:
      max-attempts: 3
      initial-interval-ms: 1000
      multiplier: 2.0
      max-interval-ms: 10000
```

- [ ] **Step 2: Update `SampleKafkaListenerAdapter.java` to build broker-neutral `MessageEnvelope` and redact sensitive headers**

- `@KafkaListener` binds `topics = "${consumer.sample.source}"`.
- `toEnvelope(ConsumerRecord<String, SamplePayload> record)` constructs `MessageEnvelope`:
  - `messageId`: header `message-id` if non-blank, otherwise `record.topic() + "-" + record.partition() + "-" + record.offset()`.
  - `source`: `record.topic()`.
  - `routingKey`: `record.key()`.
  - `headers`: UTF-8 string map of record headers, **excluding** case-insensitive sensitive header names (`authorization`, `x-api-key`, `cookie`, `set-cookie`, `sasl.jaas.config`).
  - `attributes`: `Map.of("kafka.partition", String.valueOf(record.partition()), "kafka.offset", String.valueOf(record.offset()))`.
  - `receivedAt`: `Instant.now()`.
  - `payload`: `record.value()`.

- [ ] **Step 3: Update `ApplicationConfig.java` and `KafkaConsumerConfig.java`**

- `ApplicationConfig`: pass `properties.broker()` into `new ConsumerOrchestrationService<>(properties.id(), properties.broker(), new SampleMessageProcessor(), meterRegistry, consumerLifecycleControlPort)`.
- `KafkaConsumerConfig`:
  - Configure `JacksonJsonDeserializer` with `DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES` disabled (Tolerant Reader).
  - Tag `MetricNames.MESSAGES_DEAD_LETTER` and `MetricNames.MESSAGES_RETRIED` with `MetricNames.TAG_CONSUMER, consumerId, MetricNames.TAG_BROKER, broker`.
  - Configure `DeadLetterPublishingRecoverer.setHeadersFunction(...)` to attach standard DLQ triage headers: `dlq.original-source`, `dlq.consumer-id`, `dlq.error-type`, `dlq.failed-at` (ISO-8601 UTC).

- [ ] **Step 4: Update adapter, config, BlockHound, and OTel tests**

- Update `SampleKafkaListenerAdapterTest` to verify broker-neutral `MessageEnvelope` mapping, `message-id` fallback, `kafka.partition`/`kafka.offset` in `attributes`, and redaction of `Authorization` / `X-Api-Key` headers.
- Update `KafkaConsumerConfigTest` to assert `MetricNames.MESSAGES_DEAD_LETTER` and `MetricNames.TAG_BROKER` tagging plus `dlq.*` triage headers.
- Update `BlockHoundGuardTest` and `OtelContextPropagationTest` to use `SampleFixture.envelope(...)` and the updated `ConsumerOrchestrationService` constructor.

- [ ] **Step 5: Run all unit tests (excluding Docker integration test for speed)**

Run: `./mvnw test -Dtest='!SampleConsumerIntegrationTest'`
Expected: PASS.

- [ ] **Step 6: Commit**

```bash
git add src/main/java/com/template/batchconsumer/adapter/in/kafka/SampleKafkaListenerAdapter.java \
        src/main/java/com/template/batchconsumer/config/ \
        src/main/resources/application.yml \
        src/test/java/com/template/batchconsumer/
git commit -m "feat(kafka): adopt broker-neutral envelope, tolerant reader, dlq headers, and graceful shutdown"
```

---

### Task 4: Expanded Architectural & Business Logic Guardrails (ArchUnit)

**Files:**
- Modify: `src/test/java/com/template/batchconsumer/architecture/HexagonalArchitectureTest.java`
- Create: `src/test/java/com/template/batchconsumer/architecture/BusinessLogicConventionsTest.java`

- [ ] **Step 1: Expand `HexagonalArchitectureTest.java` to block RabbitMQ & AWS SQS SDKs**

Add `"com.rabbitmq.."`, `"org.springframework.amqp.."`, `"software.amazon.awssdk.."`, `"io.awspring.."` to the forbidden packages list in `applicationDependsOnlyOnDomainAndObservabilityFacades()` and also add a matching rule on `DOMAIN_PACKAGE` banning all framework/broker SDKs.

- [ ] **Step 2: Create `BusinessLogicConventionsTest.java`**

Enforce four computational rules via ArchUnit:
1. Every concrete class implementing `MessageProcessor` resides in `..application..`.
2. Classes implementing `MessageProcessor` must not depend on `org.slf4j.LoggerFactory` (prevents scattered noise logs; orchestration owns the Canonical Log Line).
3. Classes in `..application..` outside `..application.service..` and `..application.logging..` must not call `MessageEnvelope.attributes()` (keeps business logic broker-neutral).
4. All classes in `..domain.model..` are immutable (`record` or enum or have only `final` fields).

- [ ] **Step 3: Run architecture tests**

Run: `./mvnw test -Dtest=HexagonalArchitectureTest,BusinessLogicConventionsTest`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add src/test/java/com/template/batchconsumer/architecture/
git commit -m "test(architecture): enforce multi-broker isolation and business logic conventions"
```

---

### Task 5: Computational Conventional Commit Validator

**Files:**
- Create: `scripts/validate-commit-msg.sh`
- Create: `.githooks/commit-msg`
- Create: `src/test/java/com/template/batchconsumer/tooling/CommitMessageConventionTest.java`

- [ ] **Step 1: Write `scripts/validate-commit-msg.sh` and `.githooks/commit-msg`**

`scripts/validate-commit-msg.sh` reads the first line of the commit message file (or stdin), allows `Merge ...` / `Revert ...` lines, and validates against:
```regex
^(feat|fix|refactor|test|docs|chore|perf|ci|build)(\([a-z0-9][a-z0-9._/-]*\))?!?: [^\s].{1,99}$
```
Make both scripts executable (`chmod +x`). `.githooks/commit-msg` delegates directly to `"$(git rev-parse --show-toplevel)/scripts/validate-commit-msg.sh" "$1"`.

- [ ] **Step 2: Write `CommitMessageConventionTest.java`**

Runs `scripts/validate-commit-msg.sh` via `ProcessBuilder` against temp files for:
- Valid messages: `feat(order-created): add order processor`, `fix: handle null key`, `feat(domain)!: change envelope contract`, `Merge pull request #1 from ...` -> exit code `0`.
- Invalid messages: `update code`, `FEAT: uppercase type`, `feat(): empty scope`, `feat(kafka):` (missing summary) -> non-zero exit code with helpful error output.

- [ ] **Step 3: Run `CommitMessageConventionTest`**

Run: `./mvnw test -Dtest=CommitMessageConventionTest`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add scripts/validate-commit-msg.sh .githooks/commit-msg \
        src/test/java/com/template/batchconsumer/tooling/CommitMessageConventionTest.java
git commit -m "chore(git): add zero-dependency conventional commit validator and test"
```

---

### Task 6: Sample-Based Scaffolding Script & Smoke Test

**Files:**
- Create: `scripts/scaffold-consumer.sh`
- Create: `src/test/java/com/template/batchconsumer/tooling/ScaffoldConsumerScriptTest.java`

- [ ] **Step 1: Write `scripts/scaffold-consumer.sh`**

Accepts `<kebab-case-feature>` (validates `^[a-z][a-z0-9-]*$`) and optional `--root <dir>` (default: repo root, enabling clean temp-dir smoke tests). Copies and renames from the living `sample/` slice:
- `application/sample/SamplePayload.java` -> `application/<pkg>/<Pascal>Payload.java`
- `application/sample/SampleMessageProcessor.java` -> `application/<pkg>/<Pascal>MessageProcessor.java`
- `adapter/in/kafka/SampleKafkaListenerAdapter.java` -> `adapter/in/kafka/<Pascal>KafkaListenerAdapter.java`
- Corresponding unit tests (`<Pascal>MessageProcessorTest.java`, `<Pascal>KafkaListenerAdapterTest.java`)
- Prints exact next wiring steps (`ApplicationConfig`, `KafkaConsumerConfig`, `application.yml`).
Make executable (`chmod +x`).

- [ ] **Step 2: Write `ScaffoldConsumerScriptTest.java`**

Copies `src/` into `@TempDir`, runs `scripts/scaffold-consumer.sh order-created --root <tempDir>`, and asserts:
1. Exit code is `0`.
2. Expected files exist (`OrderCreatedPayload.java`, `OrderCreatedMessageProcessor.java`, `OrderCreatedKafkaListenerAdapter.java`, and unit tests).
3. Generated files contain the right package (`application.ordercreated`) and class names, with zero leftover `SamplePayload` / `SampleMessageProcessor` / `SampleKafkaListenerAdapter` references.
4. Invalid names (e.g., `OrderCreated`, `123-bad`) fail with non-zero exit code.

- [ ] **Step 3: Run `ScaffoldConsumerScriptTest`**

Run: `./mvnw test -Dtest=ScaffoldConsumerScriptTest`
Expected: PASS.

- [ ] **Step 4: Commit**

```bash
git add scripts/scaffold-consumer.sh \
        src/test/java/com/template/batchconsumer/tooling/ScaffoldConsumerScriptTest.java
git commit -m "feat(scaffold): add sample-based consumer scaffolding script and smoke test"
```

---

### Task 7: Secrets Hygiene, AI Agent Playbooks & Documentation

**Files:**
- Create: `.env.example`
- Modify: `.gitignore`
- Create: `AGENTS.md`
- Create: `docs/agent-guides/add-business-logic.md`
- Create: `docs/agent-guides/swap-broker-adapter.md`
- Modify: `README.md`
- Modify: `CLAUDE.md`

- [ ] **Step 1: Add `.env.example` and update `.gitignore`**

Add `.env.example` with non-secret placeholder keys (`KAFKA_BOOTSTRAP_SERVERS=localhost:9092`, `KAFKA_SASL_MECHANISM=`, `KAFKA_OAUTH_TOKEN_ENDPOINT=`, `BROKER_PASSWORD=`). Update `.gitignore` to ignore `.env`, `.env.local`, `*.pem`, `*.key`, `*.jks`, `*.p12`.

- [ ] **Step 2: Create `AGENTS.md`**

Include:
- Repo map & `template-batch-consumer` blueprint link.
- Cross-language naming conventions summary.
- Gitflow & Conventional Commits rules (including `git config core.hooksPath .githooks` setup).
- Non-negotiable invariants (Hexagonal layers, zero broker SDK in core, no `LoggerFactory` in processors, no `MessageEnvelope.attributes()` in processors, Canonical Log Line only, low-cardinality metrics, zero committed secrets, prefer short-lived credentials).
- Single verification command (`./mvnw test`) and links to both agent guides.

- [ ] **Step 3: Create `docs/agent-guides/add-business-logic.md` and `docs/agent-guides/swap-broker-adapter.md`**

- `add-business-logic.md`: Scaffold command (`./scripts/scaffold-consumer.sh <feature>`), payload/processor rules, idempotency & Tolerant Reader rules, wiring steps, test conventions, computational verification gate.
- `swap-broker-adapter.md`: Untouched core files, 3 adapter/config components to implement (with concrete Kafka / RabbitMQ / SQS mapping tables, short-lived credential refresh note, `dlq.*` triage headers, graceful shutdown), ETL/bulk-write opt-in checklist (`BatchMessageProcessor`, Kafka `NON_BLOCKING_ROUTE` vs `STRICT_ORDER_SEEK`, OTel Span Links), and verification gate.

- [ ] **Step 4: Update `README.md` and `CLAUDE.md`**

Update `README.md` to reflect `template-batch-consumer` blueprint positioning, new metric names (`consumer.messages.dead_letter` + `broker` tag), Canonical Log Lines, secrets & graceful shutdown, scaffolding command, and Git hook setup. Update `CLAUDE.md` to reference `AGENTS.md` while keeping its mechanical-vs-architectural review split intact.

- [ ] **Step 5: Commit**

```bash
git add .env.example .gitignore AGENTS.md docs/agent-guides/ README.md CLAUDE.md
git commit -m "docs(agent): add AGENTS.md, contribution and broker-swap playbooks, and secrets hygiene"
```

---

### Task 8: Full Verification Gate (Including Integration Test)

**Files:**
- Modify: `src/test/java/com/template/batchconsumer/adapter/in/kafka/SampleConsumerIntegrationTest.java` (assert `dlq.original-source`, `dlq.consumer-id`, `dlq.error-type`, `dlq.failed-at` headers on DLT record)

- [ ] **Step 1: Update `SampleConsumerIntegrationTest.java` to verify standard `dlq.*` triage headers**

In `SampleConsumerIntegrationTest`, return the matched `ConsumerRecord<String, byte[]>` from `pollForKey(...)` and assert the DLT record carries `dlq.original-source`, `dlq.consumer-id`, `dlq.error-type`, and `dlq.failed-at` headers.

- [ ] **Step 2: Run full test suite (`./mvnw test`)**

Run: `./mvnw test`
Expected: ALL tests pass (Unit, `HexagonalArchitectureTest`, `BusinessLogicConventionsTest`, `BlockHoundGuardTest`, `ObservabilityContractTest`, `OtelContextPropagationTest`, `CommitMessageConventionTest`, `ScaffoldConsumerScriptTest`, and `SampleConsumerIntegrationTest`).

- [ ] **Step 3: Commit final verification updates**

```bash
git add src/test/java/com/template/batchconsumer/adapter/in/kafka/SampleConsumerIntegrationTest.java
git commit -m "test(kafka): verify standard dlq triage headers in integration test"
```
