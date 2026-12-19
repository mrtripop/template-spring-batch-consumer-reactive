# Broker-Agnostic Consumer Template — Blueprint & Reference Design

Date: 2026-12-19
Status: Approved (pending written spec review)

## 1. Purpose & Scope

This specification defines a **language- and framework-agnostic blueprint** for building event-driven consumer services that are decoupled from any specific message broker (Kafka, RabbitMQ, AWS SQS, etc.), alongside the concrete refactoring scope to align the existing Spring Boot reference repository (`template-spring-batch-consumer-reactive`) with this blueprint.

The blueprint standardizes four pillars:
1. **Project structure & architectural boundaries** (Single-Module Hexagonal + automated fitness checks).
2. **Broker-neutral interfaces & architecture** (single-message default, broker-native retry/DLQ, and an explicit extension seam for ETL / bulk-write workloads).
3. **Production observability & operational control** (broker-neutral golden metrics, OpenTelemetry tracing + Span Links for batch/ETL, Canonical Log Lines, and runtime lifecycle ops).
4. **AI-agent contribution workflow** (actionable playbooks for adding business logic and swapping brokers, enforced by computational guardrails and a thin copy-from-sample scaffolding script).

## 2. At a Glance

| Area | Decision |
|---|---|
| Target scope | Language-agnostic blueprint + Spring Boot 4 / Java 21 reference sample |
| Broker binding model | **1 service = 1 broker** (swappable inbound/outbound adapters; core is 100% broker-free) |
| Processing model | **Single-message default** (`MessageProcessor<T>`) + documented **ETL / bulk-write extension seam** (`BatchMessageProcessor<T>`) |
| Retry & Dead-Letter | **Core classifies** (`SUCCESS`, `RETRYABLE_FAILURE`, `NON_RETRYABLE_FAILURE`); **Broker Adapter executes** native retry/backoff/DLQ |
| Architecture style | Single-module Hexagonal (`domain`, `application`, `adapter.in`, `adapter.out`, `config`) |
| Metrics | Broker-neutral golden signals (`processed`, `duration`, `retried`, `dead_letter`) with strict low-cardinality tags (`consumer`, `broker`, `outcome`) |
| Tracing | OpenTelemetry W3C `traceparent` propagation; 1:1 parent-child for single-message; **OTel Span Links** for batch/ETL |
| Logging | **Canonical Log Lines** — exactly 1 wide structured JSON log line per message attempt at completion; zero raw payload / PII |
| Operational control | Standard lifecycle ops (`START`, `STOP`, `PAUSE`, `RESUME`, `STATUS`) via `ConsumerLifecycleUseCase` + `ConsumerLifecycleControlPort` |
| Agent guardrails | `AGENTS.md` + 2 playbooks + computational checks (ArchUnit, BlockHound, Observability Contract Tests) |
| Scaffolding | **Living sample slice** + **thin copy-from-sample script** (`./scripts/new-consumer.sh`) with CI smoke test |

---

## 3. Project Structure & Architectural Boundaries

Every consumer repository following this blueprint uses the same logical layout (mapped to idiomatic directories/packages in Java, Go, TypeScript, or Python):

```text
<repo-root>/
├── AGENTS.md                        # Cross-agent entrypoint: invariants, repo map, links to playbooks
├── CLAUDE.md                        # Tool-specific supplement (references AGENTS.md)
├── scripts/
│   └── new-consumer.sh              # Thin copy-from-sample generator (zero template drift)
├── docs/
│   ├── superpowers/specs/           # Blueprint & feature design specs
│   └── agent-guides/
│       ├── add-business-logic.md    # Step-by-step playbook for adding a MessageProcessor slice
│       └── swap-broker-adapter.md   # Step-by-step playbook for swapping/adding a broker adapter
├── src/main/<root-pkg>/
│   ├── domain/                      # Pure data & error taxonomy (zero framework/broker imports)
│   │   ├── model/                   # MessageEnvelope, ProcessingOutcome, ConsumerStatus
│   │   └── exception/               # RetryableProcessingException, NonRetryableProcessingException
│   ├── application/                 # Orchestration + Ports (zero broker SDK imports)
│   │   ├── port/
│   │   │   ├── in/                  # ConsumeMessageUseCase, MessageProcessor, ConsumerLifecycleUseCase
│   │   │   └── out/                 # ConsumerLifecycleControlPort, domain outbound ports
│   │   ├── service/                 # ConsumerOrchestrationService (metrics, canonical log, lifecycle)
│   │   ├── metrics/                 # MetricNames (single source of truth for metric & tag constants)
│   │   ├── logging/                 # CanonicalLogEvent / safe structured log fields
│   │   └── sample/                  # Disposable living example slice (source for new-consumer.sh)
│   ├── adapter/
│   │   ├── in/
│   │   │   ├── <broker>/            # e.g. kafka/, rabbitmq/, sqs/ — broker record -> MessageEnvelope
│   │   │   └── web/ (or ops/)       # Operational lifecycle endpoint (Actuator / HTTP)
│   │   └── out/
│   │       └── <broker>/            # e.g. kafka/ — implements ConsumerLifecycleControlPort
│   └── config/                      # Composition root: DI/wiring, broker config, properties
└── src/test/<root-pkg>/
    ├── architecture/                # HexagonalArchitectureTest, BusinessLogicConventionsTest, BlockHoundGuardTest
    ├── observability/               # OtelContextPropagationTest, ObservabilityContractTest
    ├── fixture/                     # Shared test data builders (Object Mother)
    └── <layer>/                     # Unit tests + Testcontainers integration tests
```

### Dependency & Isolation Rules (Enforced Automatically)

1. **Strict Hexagonal direction**: `config` -> `adapter.*` -> `application` -> `domain`. No reverse dependencies.
2. **No adapter shortcut**: `adapter.in.*` must never import `adapter.out.*` directly; all outbound calls pass through `application.port.out.*`.
3. **Broker isolation**: `domain` and `application` must never import any broker SDK or framework packages:
   - Java sample blocks: `org.springframework..`, `org.apache.kafka..`, `reactor.kafka..`, `com.rabbitmq..`, `org.springframework.amqp..`, `software.amazon.awssdk..`, `io.awspring..`, `io.r2dbc..`.
   - Equivalent lint rules apply in other languages (`dependency-cruiser` in TypeScript, `go-arch-lint` in Go).
4. **Observability facade exception**: `application` may depend on vendor-neutral observability facades (Micrometer, SLF4J, OpenTelemetry API) in the orchestration layer only.

---

## 4. Core Interfaces, Broker-Neutral Envelope & ETL Extension Seam

### 4.1 Broker-Neutral `MessageEnvelope<T>`

`MessageEnvelope<T>` replaces broker-specific fields (`topic`, `partition`, `offset`, `key`) with universal messaging fields:

| Field | Type | Required | Kafka | RabbitMQ | AWS SQS |
|---|---|---|---|---|---|
| `messageId` | `String` | Yes (non-blank) | Header `message-id` or `{topic}-{partition}-{offset}` | `messageProperties.messageId` or `deliveryTag` | `MessageId` |
| `consumerId` | `String` | Yes (non-blank) | Listener ID | Listener ID | Listener ID |
| `source` | `String` | Yes (non-blank) | Topic name | Queue name | Queue name |
| `routingKey` | `String` | Nullable | Record key | Routing key | `MessageGroupId` |
| `headers` | `Map<String, String>` | Yes (immutable, default empty) | Record headers (UTF-8) | AMQP headers | `MessageAttributes` |
| `attributes` | `Map<String, String>` | Yes (immutable, default empty) | `kafka.partition`, `kafka.offset` | `amqp.deliveryTag`, `amqp.exchange` | `sqs.receiptHandle`, `sqs.receiveCount` |
| `receivedAt` | `Instant` | Yes (non-null) | `Instant.now()` at adapter edge | `Instant.now()` at adapter edge | `Instant.now()` at adapter edge |
| `payload` | `T` | Yes (non-null, immutable) | Deserialized value | Deserialized body | Deserialized body |

**Boundary rule**: Business logic (`MessageProcessor<T>`) reads `payload`, `messageId`, `routingKey`, and `headers`. It must **not** call `envelope.attributes()` (enforced by ArchUnit) so business logic never silently couples to broker-specific metadata. `attributes` exists solely for adapter diagnostics and the canonical log line.

### 4.2 Core Ports & Error Classification

- **Inbound ports (`application.port.in`)**:
  - `MessageProcessor<T>`: `process(MessageEnvelope<T>) -> Mono<ProcessingOutcome>` (or synchronous `ProcessingOutcome` in imperative stacks). Primary extension point for business logic.
  - `ConsumeMessageUseCase<T>`: `consume(MessageEnvelope<T>) -> Mono<ProcessingOutcome>`. Orchestration entrypoint called by inbound broker adapters.
  - `ConsumerLifecycleUseCase`: `start(id)`, `stop(id)`, `pause(id)`, `resume(id)`, `status(id)`, `statuses()`.
- **Outbound port (`application.port.out`)**:
  - `ConsumerLifecycleControlPort`: identical lifecycle operations implemented per broker adapter (Kafka `KafkaListenerEndpointRegistry`, RabbitMQ `RabbitListenerEndpointRegistry`, SQS `MessageListenerContainerRegistry`).

#### Error Taxonomy & Native Broker Execution

Core/processor classifies outcomes only; the broker adapter executes native delivery semantics:

| Core Outcome / Exception | Meaning | Kafka Adapter | RabbitMQ Adapter | AWS SQS Adapter |
|---|---|---|---|---|
| `ProcessingOutcome.SUCCESS` | Handled cleanly | Commit offset | `basicAck` | `DeleteMessage` |
| `RetryableProcessingException` (or unhandled `RuntimeException`) | Transient failure (timeout, 5xx, DB lock) | `DefaultErrorHandler` exponential backoff -> `{source}-dlt` after `maxAttempts` | Reject/requeue to TTL retry queue or DLX retry policy | Leave un-deleted (visibility timeout + `maxReceiveCount` redrive to DLQ) |
| `NonRetryableProcessingException` (or deserialization poison pill) | Permanent failure (invalid business data, malformed payload) | Skip retries; publish immediately via `DeadLetterPublishingRecoverer` to `{source}-dlt` | `basicReject(requeue=false)` -> DLX | Explicit send to configured DLQ + `DeleteMessage` |

### 4.3 ETL / Bulk-Write Extension Seam (Optional Opt-In)

Single-message processing (`MessageProcessor<T>`) is the default for all standard event workflows. For high-throughput ETL or bulk database write workloads that require reducing network/DB round-trips, a service opts into the standard batch contract without breaking Hexagonal boundaries:

```text
interface BatchMessageProcessor<T>:
    processBatch(envelopes: List<MessageEnvelope<T>>) -> BatchProcessingResult

record BatchProcessingResult(
    succeededIds: Set<String>,
    retryableFailures: Map<String, Throwable>,
    nonRetryableFailures: Map<String, Throwable>
)
```

#### Broker Partial-Failure Semantics (Especially Kafka)

Because **Kafka commits a single cumulative offset per partition**, a Kafka batch adapter cannot skip failed records (e.g., messages 51–60 out of 100) while keeping them in the original partition. Therefore, any Kafka batch adapter implementing this seam must explicitly choose one of two documented modes according to workload SLA:

1. **`NON_BLOCKING_ROUTE` (Default for ETL / bulk write)**:
   - Persist succeeded items (1–50 and 61–100).
   - Publish failed items (51–60) to a **Retry Topic** (`retryableFailures`) or **Dead-Letter Topic** (`nonRetryableFailures`) and confirm publish success **before** committing offset 100.
   - Result: No partition blocking, no reprocessing of 61–100, no message loss. Trade-off: relaxes strict ordering for 51–60 (mitigated in ETL via idempotent upserts + version/timestamp checks).
2. **`STRICT_ORDER_SEEK` (For strict stateful ordering)**:
   - Commit up to offset 50 and seek back to the first failed index (51) (e.g., Spring Kafka `BatchListenerFailedException`).
   - Result: Preserves strict partition order. Trade-off: blocks the partition during retry and redelivers 61–100 (requires 100% idempotent writes).

For SQS (`BatchItemFailure` response) and RabbitMQ (per-delivery `basicAck`/`basicNack`), partial failures map natively per `messageId`.

*YAGNI note for the Spring Boot sample repo*: The reference sample keeps single-message (`MessageProcessor<T>`) as the active implementation and does **not** add unused dead `BatchMessageProcessor` classes; the contract lives in this blueprint and agent guides for services that opt into ETL/bulk mode.

---

## 5. Observability & Operational Control Standard

### 5.1 Broker-Neutral Golden Metrics

All metrics are emitted via a neutral facade (Micrometer in Java) using constants from `MetricNames`. Kafka-specific naming (`dlt`) is replaced with broker-neutral `dead_letter`, and every metric carries `broker`:

| Metric | Type | Allowed Tags | Meaning |
|---|---|---|---|
| `consumer.messages.processed` | Counter | `consumer`, `broker`, `outcome` | Incremented once per delivery attempt (`SUCCESS`, `RETRYABLE_FAILURE`, `NON_RETRYABLE_FAILURE`) |
| `consumer.processing.duration` | Timer / Histogram | `consumer`, `broker` | Duration of each processing attempt |
| `consumer.messages.retried` | Counter | `consumer`, `broker` | Incremented once per broker retry attempt |
| `consumer.messages.dead_letter` | Counter | `consumer`, `broker` | Incremented once per message routed to DLQ/DLT/DLX |
| `consumer.batch.size` *(ETL opt-in)* | DistributionSummary | `consumer`, `broker` | Number of messages per batch |
| `consumer.batch.duration` *(ETL opt-in)* | Timer / Histogram | `consumer`, `broker` | Duration of each batch execution |

**Cardinality guardrail**: High-cardinality values (`messageId`, `routingKey`, `userId`, raw exception messages) are **strictly forbidden** as metric tags (verified by `ObservabilityContractTest`).

### 5.2 Distributed Tracing (OpenTelemetry)

- **Context propagation**: Extract W3C `traceparent` / `tracestate` from `MessageEnvelope.headers` at the inbound adapter edge and propagate across async/reactive boundaries.
- **Single-message mode**: 1 message = 1 `CONSUMER` span (child of producer span) with OTel messaging semantic attributes (`messaging.system`, `messaging.destination.name`, `messaging.message.id`, `messaging.operation.name=process`).
- **Batch / ETL mode (OTel Span Links)**: Because a single batch processes N independent producer traces, the batch `CONSUMER` span starts a new trace and attaches **Span Links** pointing to each message's producer `(traceId, spanId)`:

```mermaid
flowchart LR
    P1["Producer Trace A<br/>(Order #101)"] -. "Span Link" .-> B["Batch Consumer Span<br/>(Trace X, batchSize=100)"]
    P2["Producer Trace B<br/>(Order #102)"] -. "Span Link" .-> B
    P3["Producer Trace C<br/>(Order #103)"] -. "Span Link" .-> B
    B --> DB["DB Bulk Upsert Span<br/>(1 query / 100 rows)"]
```

This preserves end-to-end navigation from any individual producer trace into the batch execution (and back from a slow batch to its upstream producers) without corrupting parent-child trace trees or inflating span counts.

### 5.3 Canonical Log Lines (1 Wide Line per Message Attempt)

To minimize production log storage and eliminate noisy multi-line step logging, `ConsumerOrchestrationService` emits **exactly one wide Canonical Log Line at the completion of each delivery attempt** (inspired by Stripe's canonical log lines):

```json
{
  "timestamp": "2026-12-19T08:15:02.418Z",
  "level": "WARN",
  "canonical": true,
  "consumerId": "order-created-consumer",
  "broker": "kafka",
  "source": "order-events",
  "messageId": "order-events-2-10482",
  "routingKey": "ORD-2026-9042",
  "outcome": "RETRYABLE_FAILURE",
  "durationMs": 312,
  "errorType": "DownstreamTimeoutException",
  "errorMessage": "Inventory API timed out after 300ms",
  "attrs": { "kafka.partition": "2", "kafka.offset": "10482" }
}
```

- **Log level mapping**: `SUCCESS` -> `INFO`; `RETRYABLE_FAILURE` -> `WARN`; `NON_RETRYABLE_FAILURE` -> `ERROR`.
- **Trace correlation**: `traceId` and `spanId` are injected automatically by the logging/OTel bridge (MDC).
- **Privacy guardrail**: Raw `payload` and PII/secrets must **never** be logged by default.
- **No scattered processor logs**: `MessageProcessor` implementations must not create their own `LoggerFactory` instances (enforced by ArchUnit) to guarantee 1 canonical line per attempt.

### 5.4 Operational Control Surface

Every service exposes a consistent runtime lifecycle control surface backed by `ConsumerLifecycleUseCase` -> `ConsumerLifecycleControlPort`:
- `GET /actuator/consumers` — list status of all registered consumers.
- `GET /actuator/consumers/{consumerId}` — get status of a single consumer (`404` if unknown).
- `POST /actuator/consumers/{consumerId}/{START|STOP|PAUSE|RESUME}` — mutate consumer container state (`404` if unknown).
- **Security boundary**: Management endpoints must be isolated on a separate internal port (`management.server.port`) and/or protected by authentication/authorization before production deployment.

---

## 6. AI Agent Guidelines, Computational Guardrails & Scaffolding

### 6.1 Documentation Structure for Agents

1. **`AGENTS.md`** (root entrypoint, referenced by `CLAUDE.md`): Concise repository map, non-negotiable architectural invariants, verification command (`./mvnw test`), and links to the two playbooks.
2. **`docs/agent-guides/add-business-logic.md`**: Step-by-step recipe for contributing a new consumer feature:
   - Run `./scripts/new-consumer.sh <feature-name>` to scaffold files from the living `sample/` slice.
   - Define immutable payload record and any outbound ports (`application/port/out/`).
   - Implement `MessageProcessor<Payload>` (non-blocking, classify `RetryableProcessingException` vs `NonRetryableProcessingException`, no raw payload logging).
   - Wire beans in `config/` and bind inbound adapter.
   - Write unit tests (`@Nested`, `@DisplayName`, AAA, shared `fixture.*`) and integration test.
   - Run the full computational verification gate (`./mvnw test`).
3. **`docs/agent-guides/swap-broker-adapter.md`**: Step-by-step recipe for switching or adding a broker (e.g., Kafka -> RabbitMQ or SQS):
   - **Untouched core**: `domain/`, `application/` (`MessageProcessor`, `ConsumeMessageUseCase`, `ConsumerOrchestrationService`, `MetricNames`).
   - **Replace/implement 3 components**:
     1. `adapter/in/<broker>/`: Map broker record -> `MessageEnvelope<T>`, extract W3C `traceparent`, call `ConsumeMessageUseCase`, map outcomes & deserialization failures to native retry/DLQ, and emit `retried`/`dead_letter` metrics with `broker=<name>`.
     2. `adapter/out/<broker>/`: Implement `ConsumerLifecycleControlPort` wrapping the broker's container registry.
     3. `config/<Broker>ConsumerConfig`: Wire container factory, native backoff/DLQ, and `@ConfigurationProperties`.
   - Swap broker dependency in build file, update Testcontainers integration test to the target broker, and verify `HexagonalArchitectureTest` + `ObservabilityContractTest` pass.
   - Include the ETL/bulk-write opt-in checklist (`BatchMessageProcessor<T>`, Kafka `NON_BLOCKING_ROUTE` vs `STRICT_ORDER_SEEK`, OTel Span Links).

### 6.2 Computational Feedback (Fail-Fast Guardrails)

Rules that can be checked mechanically are enforced in CI rather than left as prose:

| Guardrail Suite | What It Enforces |
|---|---|
| `HexagonalArchitectureTest` (ArchUnit) | Layer dependency direction; no `adapter.in` -> `adapter.out`; bans Kafka, RabbitMQ, SQS, Spring, and R2DBC imports from `domain` and `application` |
| `BusinessLogicConventionsTest` (ArchUnit) | Every `MessageProcessor` implementation resides in `application..`; `MessageProcessor` implementations must not import `org.slf4j.LoggerFactory`; `MessageProcessor` implementations (any `application..` class outside `application.service..` and `application.logging..`) must not call `MessageEnvelope.attributes()` (keeps business logic broker-neutral while letting orchestration emit canonical logs); `domain.model` types are immutable (`record` or all-final fields) |
| `BlockHoundGuardTest` | Fails if any blocking call enters non-blocking reactive threads outside the single outermost adapter bridge |
| `ObservabilityContractTest` | Verifies every emitted consumer metric uses constants from `MetricNames` with only allowed low-cardinality tags (`consumer`, `broker`, `outcome`), and verifies `ConsumerOrchestrationService` emits **exactly 1 Canonical Log Line** per delivery attempt containing required fields and excluding raw payload |
| `OtelContextPropagationTest` | Verifies W3C trace context propagates intact across the reactive processing chain |

### 6.3 Thin Copy-from-Sample Scaffolding (`scripts/new-consumer.sh`)

To eliminate agent hallucination when creating a new consumer slice **without** incurring the maintenance burden of separate template files (template drift):

- `scripts/new-consumer.sh <kebab-case-name>` copies and renames the living `sample/` slice (`SamplePayload`, `SampleMessageProcessor`, `SampleKafkaListenerAdapter`, and their corresponding unit test + fixture skeletons) into `application/<feature>/` and `adapter/in/<broker>/`, printing the exact remaining wiring steps in `config/` and `application.yml`.
- Because `sample/` is compiled and tested in CI on every commit, the generator source can never drift out of sync with the real architecture.
- A JUnit smoke test (`NewConsumerScriptTest`) invokes `scripts/new-consumer.sh` against a temporary workspace copy during `./mvnw test` and verifies all expected files are generated with valid package/class names and zero leftover `Sample` references.

---

## 7. Spring Boot Reference Sample Refactoring Scope

In `template-spring-batch-consumer-reactive`, the implementation plan will execute these focused changes:

1. **Broker-neutral `MessageEnvelope<T>`**: Replace `(consumerId, topic, partition, offset, key, payload)` with `(messageId, consumerId, source, routingKey, headers, attributes, receivedAt, payload)` with immutable defensive copies for `headers` and `attributes`.
2. **Broker-neutral metrics & Canonical Log Line**:
   - Rename `MetricNames.MESSAGES_DLT` -> `MetricNames.MESSAGES_DEAD_LETTER` (`consumer.messages.dead_letter`) and add `MetricNames.TAG_BROKER` (`broker`).
   - Update `ConsumerOrchestrationService` to accept `brokerName`, tag metrics with `broker`, and emit **1 structured Canonical Log Line** per delivery attempt (at `INFO` / `WARN` / `ERROR` based on outcome, without raw payload).
   - Update `KafkaConsumerConfig` to tag `retried` and `dead_letter` metrics with `broker="kafka"`.
3. **Update Kafka sample adapter**: Update `SampleKafkaListenerAdapter` to construct the new broker-neutral `MessageEnvelope<SamplePayload>` (populating `messageId`, `source`, `routingKey`, `headers`, `attributes` with `kafka.partition`/`kafka.offset`, and `receivedAt`).
4. **Add Computational Guardrails**:
   - Expand `HexagonalArchitectureTest` to ban RabbitMQ (`com.rabbitmq..`, `org.springframework.amqp..`) and AWS SQS (`software.amazon.awssdk..`, `io.awspring..`) from `domain`/`application`.
   - Add `BusinessLogicConventionsTest` and `ObservabilityContractTest`.
5. **Add Agent Guidelines & Scaffolding**:
   - Add `AGENTS.md`, `docs/agent-guides/add-business-logic.md`, `docs/agent-guides/swap-broker-adapter.md`.
   - Add `scripts/new-consumer.sh` + smoke verification.
   - Update `README.md` and `CLAUDE.md` to reflect the broker-agnostic blueprint, Canonical Log Lines, new metric names, and agent playbooks.
6. **Verify end-to-end**: Run full `./mvnw test` (unit, ArchUnit, BlockHound, observability contract, OTel propagation, Testcontainers Kafka integration) and ensure all checks pass.

---

## 8. Decision Log & Future Considerations

1. **Approach 1 (Single-Module Hexagonal + Broker-Neutral Envelope) over Approach 2 (Multi-Module SPI)**:
   - Chosen because 1 service = 1 broker does not justify multi-module build boilerplate, and single-module Hexagonal with automated fitness tests ports cleanly across Java, Go, TypeScript, and Python.
2. **Future Consideration — Approach 3 (Framework / Sidecar Abstraction such as Spring Cloud Stream or Dapr)**:
   - Deferred for now because it couples the blueprint to a specific runtime/sidecar and obscures broker-native retry/DLQ/backpressure tuning in production.
   - **Revisit trigger**: If the organization standardizes on a unified sidecar mesh (e.g., Dapr across Kubernetes clusters) or needs runtime broker switching across dozens of polyglot services without writing per-broker adapters.
3. **Thin Copy-from-Sample Script over Dedicated NestJS-Style CLI**:
   - Chosen to capture the low-hallucination benefit of single-command scaffolding while avoiding template drift and AST-maintenance overhead.
   - **Revisit trigger**: If a dedicated platform team maintains >10 consumer templates/month across multiple teams and needs automated AST wiring into config files.
4. **Core Classifies, Broker Adapter Executes Retry/DLQ**:
   - Avoids fighting broker-native durability guarantees (SQS visibility timeout/redrive, RabbitMQ DLX, Kafka `DefaultErrorHandler`) and prevents in-memory retry loss on pod restarts.
5. **Canonical Log Lines over Multi-Line Lifecycle Logging**:
   - Reduces log storage volume and eliminates noise in high-throughput production consumers while enabling single-query aggregation and incident discovery.
