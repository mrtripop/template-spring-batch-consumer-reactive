# Playbook: Swap Broker Adapter

This repository binds **1 service = 1 broker**. Swapping Kafka for RabbitMQ, AWS SQS, or another broker keeps the entire core untouched and replaces only the broker adapters and wiring.

## Untouched Core

Do not modify these packages when swapping brokers:

- `src/main/java/com/template/batchconsumer/domain/` (`MessageEnvelope`, `ProcessingOutcome`, `ConsumerStatus`, `RetryableProcessingException`, `NonRetryableProcessingException`)
- `src/main/java/com/template/batchconsumer/application/port/` (`MessageProcessor`, `ConsumeMessageUseCase`, `ConsumerLifecycleUseCase`, `ConsumerLifecycleControlPort`)
- `src/main/java/com/template/batchconsumer/application/service/ConsumerOrchestrationService.java`
- `src/main/java/com/template/batchconsumer/application/logging/CanonicalLogFormatter.java`
- `src/main/java/com/template/batchconsumer/application/metrics/MetricNames.java`
- Feature slices under `src/main/java/com/template/batchconsumer/application/<feature>/`
- `src/main/java/com/template/batchconsumer/adapter/in/web/ConsumerLifecycleEndpoint.java`

## Replace 3 Components

### 1. Inbound broker listener: `adapter/in/<broker>/<Feature><Broker>ListenerAdapter.java`

- Map each native broker record to the 8-field immutable `MessageEnvelope<T>`.
- Strip sensitive transport headers case-insensitively before building `headers` (matching `SampleKafkaListenerAdapter.SENSITIVE_HEADERS`: `authorization`, `x-api-key`, `cookie`, `set-cookie`, `sasl.jaas.config`).
- Extract W3C `traceparent` / `tracestate` at the adapter edge and open the `CONSUMER` span so context propagates across reactive hops (`OtelContextPropagationTest`). Note: OpenTelemetry dependencies are currently `test`-scoped in `pom.xml`, so enabling live OTel tracing in a real adapter requires adding runtime OTel/tracing dependencies (with explicit approval).
- Invoke `ConsumeMessageUseCase.consume(envelope)`. If the broker listener API is imperative, keep a single outermost `.block(blockTimeout)` handoff; if reactive, return the `Mono` directly without blocking.
- Map outcomes and deserialization failures to the broker's native retry/DLQ mechanism (tables below).
- Attach standard DLQ triage headers (`dlq.original-source`, `dlq.consumer-id`, `dlq.error-type`, `dlq.failed-at`) and preserve `traceparent`.
- Emit `MetricNames.MESSAGES_RETRIED` and `MetricNames.MESSAGES_DEAD_LETTER` tagged with both `MetricNames.TAG_CONSUMER` and `MetricNames.TAG_BROKER` (`kafka`, `rabbitmq`, `sqs`, `pubsub`).

### 2. Outbound lifecycle adapter: `adapter/out/<broker>/<Broker>ListenerLifecycleAdapter.java`

- Implement `ConsumerLifecycleControlPort` (`start`, `stop`, `pause`, `resume`, `status`, `statuses`) wrapping the target broker's listener container registry.
- Throw `NoSuchElementException` for unknown `consumerId` so `ConsumerLifecycleEndpoint` translates it to HTTP `404`.

### 3. Configuration & wiring: `config/<Broker>ConsumerConfig.java`

- Configure the listener container factory and Tolerant Reader deserializer (`JsonMapper` with `DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES` disabled) wrapped so malformed payloads enter the error/DLQ path instead of wedging consumption.
- Wire native exponential backoff, DLQ routing, and typed `@ConfigurationProperties` (`consumer.<feature>.broker: <broker>`).
- Update `ApplicationConfig.java` to construct `<Broker>ListenerLifecycleAdapter` for `ConsumerLifecycleControlPort`.
- Keep graceful shutdown timeouts ascending: `block-timeout-ms` < container `shutdownTimeout` < `spring.lifecycle.timeout-per-shutdown-phase` (`25s`) < Kubernetes `terminationGracePeriodSeconds` (`30s`), and shorter than broker redelivery timeouts (Kafka `max.poll.interval.ms`, SQS `VisibilityTimeout`).
- Keep health probes separated: intentional `PAUSE`/`STOP` must never fail Liveness; individual poison-pill failures must never fail Readiness.

## Broker Mapping Reference

### `MessageEnvelope<T>` fields

| Field | Kafka | RabbitMQ | AWS SQS |
|---|---|---|---|
| `messageId` | Header `message-id` or `{topic}-{partition}-{offset}` | `messageProperties.messageId` or `deliveryTag` | `MessageId` |
| `consumerId` | Listener ID | Listener ID | Listener ID |
| `source` | Topic name | Queue name | Queue name |
| `routingKey` | Record key | Routing key | `MessageGroupId` |
| `headers` | Record headers (UTF-8, redacted) | AMQP headers (redacted) | `MessageAttributes` (redacted) |
| `attributes` | `kafka.partition`, `kafka.offset` | `amqp.deliveryTag`, `amqp.exchange` | `sqs.receiptHandle`, `sqs.receiveCount` |
| `receivedAt` | Adapter receive `Instant` | Adapter receive `Instant` | Adapter receive `Instant` |
| `payload` | Deserialized value | Deserialized body | Deserialized body |

### Outcomes & error handling

| Core outcome / error | Kafka | RabbitMQ | AWS SQS |
|---|---|---|---|
| `ProcessingOutcome.SUCCESS` | Commit offset | `basicAck` | `DeleteMessage` |
| `RetryableProcessingException` (or unhandled runtime error) | Exponential backoff retry -> `{source}-dlq`/`-dlt` after `max-attempts` | Reject/requeue to TTL retry queue or DLX retry policy | Leave un-deleted (visibility timeout + `maxReceiveCount` redrive to DLQ) |
| `NonRetryableProcessingException` (or deserialization failure) | Skip retries; publish immediately to `{source}-dlq`/`-dlt` | `basicReject(requeue=false)` -> DLX | Send to DLQ + `DeleteMessage` |

### Standard DLQ triage headers

| Header | Value | Carrier |
|---|---|---|
| `dlq.original-source` | Original topic/queue (`envelope.source()`) | Kafka header / AMQP header / SQS `MessageAttribute` |
| `dlq.consumer-id` | Failing consumer ID (`envelope.consumerId()`) | Kafka header / AMQP header / SQS `MessageAttribute` |
| `dlq.error-type` | Root error class name (no secrets or raw payload; preserve `DeserializationException` when wrapped) | Kafka header / AMQP header / SQS `MessageAttribute` |
| `dlq.failed-at` | UTC ISO-8601 timestamp | Kafka header / AMQP header / SQS `MessageAttribute` |
| `traceparent` | Preserved W3C trace context | Kafka header / AMQP header / SQS `MessageAttribute` |

### Short-lived credential refresh

Prefer ephemeral, auto-refreshing credentials injected at runtime via `CredentialProviderPort` (`consumer.credentials.mode=file|http`) with zero vendor SDK dependencies (never committed):

- **Kafka**: Use `CredentialTokenSupplier` for SASL `OAUTHBEARER` token refresh callbacks without stopping consumers, or `KafkaCredentialRotationCoordinator` (graceful container recycle via `ConsumerLifecycleControlPort`) for rotating SASL/SCRAM credentials without pod restarts.
- **AWS SQS**: AWS STS / IRSA workload identity (`DefaultCredentialsProvider` refreshes before expiry) or mounted CSI files via `MountedFileCredentialAdapter`.
- **RabbitMQ / DB / HTTP**: Inject `CredentialProviderPort` into outbound adapters and wrap auth-sensitive calls with `CredentialAuthRetryOperator` (proactive refresh + single-flight retry on auth failure) so pods rotate without restarts or dropped in-flight messages.

## Swap Dependencies & Verify

1. Replace `spring-kafka` / `spring-kafka-test` / `org.testcontainers:kafka` in `pom.xml` with the target broker dependencies (get explicit approval before adding new dependencies).
2. `HexagonalArchitectureTest` already blocks Kafka (`org.apache.kafka..`, `reactor.kafka..`), RabbitMQ/AMQP (`com.rabbitmq..`, `org.springframework.amqp..`), and AWS SDK/Spring Cloud AWS (`software.amazon.awssdk..`, `io.awspring..`) in `domain` and `application`. If adopting another SDK (e.g., GCP Pub/Sub), add its package pattern to `FRAMEWORK_AND_BROKER_PACKAGES` in `src/test/java/com/template/batchconsumer/architecture/HexagonalArchitectureTest.java`.
3. Replace `SampleConsumerIntegrationTest` with a Testcontainers test for the target broker (success, retry exhaustion to DLQ, non-retryable immediate DLQ with `dlq.*` headers + `traceparent`, poison-pill deserialization).
4. Run `./mvnw test`.

## ETL / Bulk-Write Opt-In Checklist

Only opt in when a concrete service needs bulk throughput (YAGNI: do **not** commit unused `BatchMessageProcessor` classes into starter repos).

- [ ] Define `BatchMessageProcessor<T>` returning `BatchProcessingResult(succeededIds, retryableFailures, nonRetryableFailures)`.
- [ ] For **Kafka**, explicitly choose and document one partial-failure mode:
  - `NON_BLOCKING_ROUTE` (default for ETL/bulk write): persist succeeded items, publish failed items to `{source}-retry` or `{source}-dlq`, confirm publish success **before** committing the batch offset (relaxes ordering for failed items; pair with idempotent upserts + version/timestamp checks).
  - `STRICT_ORDER_SEEK` (strict stateful ordering): commit up to the offset before the first failure and seek back (blocks the partition and redelivers subsequent items; requires 100% idempotent writes).
- [ ] For **AWS SQS** (`BatchItemFailure`) and **RabbitMQ** (per-delivery `basicAck`/`basicNack`), map partial failures per `messageId`.
- [ ] **Tracing**: start a new batch `CONSUMER` span and attach **OTel Span Links** to each message's producer `(traceId, spanId)`.
- [ ] **Metrics** (opt-in, low-cardinality tags `consumer` and `broker` only): add `consumer.batch.size` (DistributionSummary/Histogram) and `consumer.batch.duration` (Timer/Histogram) to `MetricNames`.
