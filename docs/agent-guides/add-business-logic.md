# Playbook: Add Business Logic (New Consumer Slice)

Follow these steps to add a new consumer feature using the living `sample/` slice as the template.

## 1. Scaffold the slice

```bash
./scripts/scaffold-consumer.sh <kebab-case-name>
# Example:
./scripts/scaffold-consumer.sh order-created
```

The script copies and renames the living sample into 6 files (`<pkg>` strips hyphens; `<Pascal>` is PascalCase):

- `src/main/java/com/template/batchconsumer/application/<pkg>/<Pascal>Payload.java`
- `src/main/java/com/template/batchconsumer/application/<pkg>/<Pascal>MessageProcessor.java`
- `src/main/java/com/template/batchconsumer/adapter/in/kafka/<Pascal>KafkaListenerAdapter.java`
- `src/test/java/com/template/batchconsumer/application/<pkg>/<Pascal>MessageProcessorTest.java`
- `src/test/java/com/template/batchconsumer/adapter/in/kafka/<Pascal>KafkaListenerAdapterTest.java`
- `src/test/java/com/template/batchconsumer/fixture/<Pascal>Fixture.java`

Notes:
- `consumerProperties()` is stripped from `<Pascal>Fixture.java` until `<Pascal>ConsumerProperties` exists.
- The script refuses to overwrite existing files and stages output atomically; pass `--root <dir>` to run against a temp copy.

## 2. Define payload and outbound ports

- Keep `<Pascal>Payload` as a Java `record` with no Spring or broker SDK annotations/types.
- If business logic calls external APIs or persistence, declare an outbound port interface in `src/main/java/com/template/batchconsumer/application/port/out/` and implement it under `adapter/out/<system>/`.

## 3. Implement `MessageProcessor<Payload>`

Implement `com.template.batchconsumer.application.port.in.MessageProcessor<<Pascal>Payload>` inside `application.<pkg>`:

- Return `Mono<ProcessingOutcome>` using non-blocking reactive code only (no `.block()`, `Thread.sleep()`, or blocking I/O on non-blocking schedulers; guarded by `BlockHoundGuardTest`).
- Classify failures explicitly:
  - Throw/error `RetryableProcessingException` (or let unhandled runtime errors propagate) for transient failures (timeouts, 5xx, lock contention) -> broker retry with exponential backoff, then DLQ/DLT.
  - Throw/error `NonRetryableProcessingException` for permanent failures (invalid business data, contract violations) -> skip retries and route straight to DLQ/DLT.
- Enforce at-least-once idempotency: derive your idempotency key from a stable business field in `payload` or `envelope.headers().get("idempotency-key")`. Never use volatile broker delivery handles (`sqs.receiptHandle`, `amqp.deliveryTag`).
- Never depend on `org.slf4j.LoggerFactory` (`ConsumerOrchestrationService` owns the single Canonical Log Line) and never access `MessageEnvelope.attributes()` (including method references). Both are enforced by `BusinessLogicConventionsTest`.
- Do not include raw payloads or secret headers in exception messages.

## 4. Wire configuration and beans

1. **Properties record**: create `src/main/java/com/template/batchconsumer/config/<Pascal>ConsumerProperties.java` annotated with `@ConfigurationProperties(prefix = "consumer.<feature>")`, modeled on `SampleConsumerProperties` (`id`, `broker`, `source`, `concurrency`, `blockTimeoutMs`, `autoOffsetReset`, `retry`). Restore `consumerProperties()` in `<Pascal>Fixture.java` if unit tests need it.
2. **`ApplicationConfig.java`**:
   - Register `ConsumerOrchestrationService<<Pascal>Payload>` (`<camel>ConsumerOrchestrationService`) with `properties.id()`, `properties.broker()`, `new <Pascal>MessageProcessor()`, `meterRegistry`, and `consumerLifecycleControlPort`.
   - Register a `ConsumeMessageUseCase<<Pascal>Payload>` alias bean. Keep `@Primary` on the alias (or add `@Qualifier` in the listener adapter) so Spring does not see ambiguity between `ConsumerOrchestrationService<<Pascal>Payload>` and the alias.
   - Keep **one** `ConsumerLifecycleUseCase` bean because `ConsumerLifecycleControlPort` wraps the shared `KafkaListenerEndpointRegistry`.
3. **`KafkaConsumerConfig.java`**:
   - Add `<Pascal>ConsumerProperties.class` to `@EnableConfigurationProperties`.
   - Register `<camel>ConsumerFactory` using Jackson 3 `tools.jackson.databind.json.JsonMapper` with `DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES` disabled (Tolerant Reader), `JacksonJsonDeserializer<<Pascal>Payload>` with `addTrustedPackages(...)`, wrapped in `ErrorHandlingDeserializer`.
   - Register a **dedicated** `DefaultErrorHandler` bean tagged with this consumer's `properties.id()` and `properties.broker()` on `MetricNames.MESSAGES_RETRIED` and `MetricNames.MESSAGES_DEAD_LETTER`, configured with `DeadLetterPublishingRecoverer` attaching `dlq.original-source`, `dlq.consumer-id`, `dlq.error-type`, and `dlq.failed-at` (plus `addNotRetryableExceptions(NonRetryableProcessingException.class)`). Reusing another consumer's error handler mislabels metrics and `dlq.consumer-id`. Once a second `DefaultErrorHandler` bean exists, inject by matching bean/parameter name or `@Qualifier` on both container factories to avoid ambiguous autowiring.
   - Register `<camel>KafkaListenerContainerFactory` referencing the dedicated error handler and setting `shutdownTimeout` to `properties.blockTimeoutMs() + SHUTDOWN_HEADROOM_MS` (`2_000L`).
4. **`src/main/resources/application.yml`**: add `consumer.<feature>` matching `SampleConsumerProperties`:

   ```yaml
   consumer:
     <feature>:
       id: <feature>-consumer
       broker: kafka
       source: <feature>-events
       concurrency: 3
       block-timeout-ms: 20000
       auto-offset-reset: earliest
       retry:
         max-attempts: 3 # retries AFTER initial delivery (4 total attempts)
         initial-interval-ms: 1000
         multiplier: 2.0
         max-interval-ms: 10000
   ```

   Keep the shutdown budget ascending: `block-timeout-ms` (`20s`) < container `shutdownTimeout` (`22s`) < `spring.lifecycle.timeout-per-shutdown-phase` (`25s`) < Kubernetes `terminationGracePeriodSeconds` (`30s`).

*Replacing the sample slice:* delete `SamplePayload`, `SampleMessageProcessor`, `SampleKafkaListenerAdapter`, `SampleConsumerProperties`, their tests, and `SampleFixture` only after wiring your real consumer — update callers and tests referencing `Sample*` and `SampleFixture` (`ApplicationConfig`, `KafkaConsumerConfig`, `SampleConsumerIntegrationTest`, `KafkaConsumerConfigTest`, `ConsumerOrchestrationServiceTest`, `KafkaListenerLifecycleAdapterTest`, `ObservabilityContractTest`, `OtelContextPropagationTest`), and note that `scripts/scaffold-consumer.sh` and `ScaffoldConsumerScriptTest` read from `sample/`, so update or remove them together if you drop `sample/`.

## 5. Write tests

Follow the conventions in `CLAUDE.md`:
- `@DisplayName` on classes and methods (business language), `@Nested` scenario groups, explicit `// Arrange` / `// Act` / `// Assert` comments, imports instead of inline FQCNs, and shared `<Pascal>Fixture` constants/builders (no literals repeated across Arrange/Act and Assert).
- Unit tests: cover `SUCCESS`, `RetryableProcessingException`, `NonRetryableProcessingException`, and idempotency in `<Pascal>MessageProcessorTest`; cover `MessageEnvelope` mapping, `message-id` fallback, sensitive header redaction, and `kafka.partition`/`kafka.offset` attributes in `<Pascal>KafkaListenerAdapterTest`.
- Integration test: add or update a Testcontainers Kafka test modeled on `SampleConsumerIntegrationTest` (success, retry exhaustion to `{source}-dlt`, and immediate non-retryable DLT with `dlq.*` triage headers). Poison-pill / `DeserializationException` handling is covered by unit tests in `KafkaConsumerConfigTest`; add a poison-pill integration test case in your real service.

## 6. Verify

```bash
# Fast local unit + guardrail feedback without Docker (skips @Nested integration classes too):
./mvnw test -Dtest='!SampleConsumerIntegrationTest,!SampleConsumerIntegrationTest$*'

# Full verification gate (includes Docker-backed SampleConsumerIntegrationTest):
./mvnw test
```
