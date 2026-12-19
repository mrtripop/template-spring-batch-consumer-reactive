# Broker-Agnostic Consumer Template (`template-batch-consumer`) — Blueprint & Reference Design

Date: 2026-12-19
Status: Approved (revised for language/framework neutrality + naming conventions; pending written spec review)

## 1. Purpose & Scope

This specification defines a **language-, framework-, and execution-model-agnostic blueprint** for building event-driven consumer applications (`template-batch-consumer`) that are decoupled from any specific message broker (Kafka, RabbitMQ, AWS SQS, etc.) and portable across stacks (e.g., Spring Boot, Quarkus, Go, TypeScript, Python) and concurrency models (blocking/virtual threads, reactive, async/await, goroutines).

The blueprint standardizes five pillars:
1. **Cross-language naming conventions** (repositories, layers, types, config keys, metrics, logs).
2. **Project structure & architectural boundaries** (Single-Module Hexagonal + automated fitness checks).
3. **Broker-neutral interfaces & architecture** (single-message default, broker-native retry/DLQ, and an explicit extension seam for ETL / bulk-write workloads).
4. **Production observability & operational control** (broker-neutral golden metrics, OpenTelemetry tracing + Span Links for batch/ETL, Canonical Log Lines, and runtime lifecycle ops).
5. **AI-agent contribution workflow** (actionable playbooks for adding business logic and swapping brokers, enforced by computational guardrails and a sample-based scaffolding script).

The existing repository (`template-spring-batch-consumer-reactive`, planned to be renamed to `template-batch-consumer`) serves purely as **one concrete reference sample implementation** (Section 8) proving the blueprint end-to-end — never as a runtime constraint on the blueprint itself.

## 2. At a Glance

| Area | Decision |
|---|---|
| Target scope | Language-, framework-, and runtime-agnostic blueprint (`template-batch-consumer`) |
| Reference sample | Current repo (Java 21 / Spring Boot) refactored to conform to this blueprint; future stacks (e.g., Quarkus, Go, TS) follow the same contract |
| Broker binding model | **1 service = 1 broker** (swappable inbound/outbound adapters; core is 100% broker-free) |
| Execution model | **Stack-defined** — imperative/virtual threads, reactive, or async/await; blueprint interfaces express pure contracts without tying to `Mono`/`Flux` or any async library |
| Processing model | **Single-message default** (`MessageProcessor<T>`) + documented **ETL / bulk-write extension seam** (`BatchMessageProcessor<T>`) |
| Delivery resilience | At-least-once idempotency contract; Tolerant Reader deserialization (ignore unknown fields); standard DLQ triage headers (`dlq.*`); graceful `SIGTERM` in-flight drain |
| Retry & Dead-Letter | **Core classifies** (`SUCCESS`, `RETRYABLE_FAILURE`, `NON_RETRYABLE_FAILURE`); **Broker Adapter executes** native retry/backoff/DLQ |
| Architecture style | Single-module Hexagonal (`domain`, `application`, `adapter.in`, `adapter.out`, `config`) |
| Metrics | Broker-neutral golden signals (`processed`, `duration`, `retried`, `dead_letter`) with strict low-cardinality tags (`consumer`, `broker`, `outcome`) |
| Tracing | OpenTelemetry W3C `traceparent` propagation; 1:1 parent-child for single-message; **OTel Span Links** for batch/ETL |
| Logging | **Canonical Log Lines** — exactly 1 wide structured JSON log line per message attempt at completion; zero raw payload / PII |
| Operational control | Standard lifecycle ops (`START`, `STOP`, `PAUSE`, `RESUME`, `STATUS`) via `ConsumerLifecycleUseCase` + `ConsumerLifecycleControlPort` |
| Secrets management | Zero committed secrets; prefer short-lived auto-refreshing credentials (OIDC/STS, `OAUTHBEARER`, Vault dynamic leases, short-lived mTLS); runtime injection; log redaction; secret scanning (`gitleaks`) |
| Agent guardrails | `AGENTS.md` + 2 playbooks + Gitflow & Conventional Commits + stack-native computational checks (architecture lint, observability contract tests, secret scanning, commit lint) |
| Scaffolding | **Living sample slice** + **sample-based scaffold script** (`./scripts/scaffold-consumer.sh`) with automated smoke test |

---

## 3. Cross-Language Naming Conventions

Strict, uniform naming ensures humans and AI agents recognize every concept immediately across Spring Boot, Quarkus, Go, TypeScript, and Python repositories.

### 3.1 Repository & Feature Identifiers

| Artifact | Convention | Example |
|---|---|---|
| Template repository | `template-batch-consumer` (or `template-batch-consumer-<stack>` if split per stack) | `template-batch-consumer`, `template-batch-consumer-quarkus` |
| Concrete consumer service repo | `<domain>-<capability>-consumer` (`kebab-case`) | `order-fulfillment-consumer` |
| Feature / slice name | `kebab-case` in config/scripts; idiomatic module name in code | `order-created` -> `order_created` / `ordercreated` |
| `consumerId` | `kebab-case`, ends with `-consumer` | `order-created-consumer` |
| `broker` identifier | lowercase canonical name | `kafka`, `rabbitmq`, `sqs`, `pubsub` |
| Dead-letter destination | `{source}-dlq` (or `{source}-dlt` when Kafka org convention requires `-dlt`) | `order-events-dlq` |
| Retry destination (ETL non-blocking) | `{source}-retry` | `order-events-retry` |

### 3.2 Canonical Architecture Layers & Type Names

All stacks MUST keep the same **semantic names** for layers, ports, domain types, and services, adapting only casing to language idioms:

| Concept | Canonical Name | Java (Spring / Quarkus) | TypeScript | Go | Python |
|---|---|---|---|---|---|
| Domain models dir | `domain/model` | `domain.model` | `domain/model/` | `internal/domain/model` | `domain/model/` |
| Domain errors dir | `domain/exception` (or `error`) | `domain.exception` | `domain/error/` | `internal/domain/errs` | `domain/errors/` |
| Inbound ports dir | `application/port/in` | `application.port.in` | `application/port/in/` | `internal/application/port/in` | `application/port/inbound/` |
| Outbound ports dir | `application/port/out` | `application.port.out` | `application/port/out/` | `internal/application/port/out` | `application/port/outbound/` |
| Orchestration dir | `application/service` | `application.service` | `application/service/` | `internal/application/service` | `application/service/` |
| Observability constants | `application/observability` (or `metrics`) | `MetricNames` | `metric-names.ts` | `metric_names.go` | `metric_names.py` |
| Inbound broker adapter | `adapter/in/<broker>` | `adapter.in.<broker>` | `adapter/in/<broker>/` | `internal/adapter/in/<broker>` | `adapter/inbound/<broker>/` |
| Inbound ops adapter | `adapter/in/ops` (or `web`) | `adapter.in.web` / `ops` | `adapter/in/ops/` | `internal/adapter/in/ops` | `adapter/inbound/ops/` |
| Outbound broker adapter | `adapter/out/<broker>` | `adapter.out.<broker>` | `adapter/out/<broker>/` | `internal/adapter/out/<broker>` | `adapter/outbound/<broker>/` |
| Composition root | `config` | `config` | `config/` | `internal/config` | `config/` |

#### Canonical Core Symbols (Must Keep Identical Semantics Across Stacks)

- **Domain Models**: `MessageEnvelope<T>`, `ProcessingOutcome` (`SUCCESS`, `RETRYABLE_FAILURE`, `NON_RETRYABLE_FAILURE`), `ConsumerStatus` (`RUNNING`, `PAUSED`, `STOPPED`), `BatchProcessingResult` *(ETL opt-in)*.
- **Domain Errors**: `RetryableProcessingError` / `RetryableProcessingException`, `NonRetryableProcessingError` / `NonRetryableProcessingException`.
- **Ports**: `MessageProcessor<T>`, `BatchMessageProcessor<T>` *(ETL opt-in)*, `ConsumeMessageUseCase<T>`, `ConsumerLifecycleUseCase`, `ConsumerLifecycleControlPort`.
- **Orchestration**: `ConsumerOrchestrationService`.
- **Adapters**: `<Feature><Broker>ListenerAdapter` (e.g., `OrderCreatedKafkaListenerAdapter`, `OrderCreatedSqsListenerAdapter`), `<Broker>ListenerLifecycleAdapter`, `ConsumerLifecycleEndpoint` (or `ConsumerLifecycleHandler`).
- **Constants**: `MetricNames` (single source of truth for metric names and tag keys).

### 3.3 Configuration, Metrics & Log Field Naming

- **Config keys**: hierarchical `kebab-case` (YAML/properties) or `UPPER_SNAKE_CASE` (env vars) under `consumer.<feature>.*`:
  - `consumer.<feature>.id`
  - `consumer.<feature>.broker` (`kafka` | `rabbitmq` | `sqs`)
  - `consumer.<feature>.source` (topic or queue name)
  - `consumer.<feature>.concurrency`
  - `consumer.<feature>.retry.{max-attempts,initial-interval-ms,multiplier,max-interval-ms}`
- **Metrics**: dot-separated `lowercase.snake_case` (`consumer.messages.processed`, `consumer.messages.dead_letter`, `consumer.processing.duration`).
- **Canonical log fields**: `camelCase` JSON keys following OpenTelemetry/observability conventions (`traceId`, `spanId`, `consumerId`, `broker`, `source`, `messageId`, `routingKey`, `outcome`, `durationMs`, `errorType`, `errorMessage`, `deadLettered`, `attrs`).

---

## 4. Project Structure & Architectural Boundaries

Every consumer repository following this blueprint uses the same single-module Hexagonal layout:

```text
<repo-root>/
├── AGENTS.md                        # Cross-agent entrypoint: invariants, repo map, links to playbooks
├── scripts/
│   └── scaffold-consumer.sh         # Sample-based scaffold script (zero template drift)
├── docs/
│   ├── superpowers/specs/           # Blueprint & feature design specs
│   └── agent-guides/
│       ├── add-business-logic.md    # Step-by-step playbook for adding a MessageProcessor slice
│       └── swap-broker-adapter.md   # Step-by-step playbook for swapping/adding a broker adapter
├── src/main/<root>/
│   ├── domain/                      # Pure data & error taxonomy (zero framework/broker imports)
│   │   ├── model/                   # MessageEnvelope, ProcessingOutcome, ConsumerStatus
│   │   └── exception/ (or error/)   # Retryable & NonRetryable errors
│   ├── application/                 # Orchestration + Ports (zero framework/broker SDK imports)
│   │   ├── port/
│   │   │   ├── in/                  # ConsumeMessageUseCase, MessageProcessor, ConsumerLifecycleUseCase
│   │   │   └── out/                 # ConsumerLifecycleControlPort, domain outbound ports
│   │   ├── service/                 # ConsumerOrchestrationService (metrics, canonical log, lifecycle)
│   │   ├── metrics/                 # MetricNames (single source of truth)
│   │   └── sample/                  # Disposable living example slice (source for scaffold-consumer.sh)
│   ├── adapter/
│   │   ├── in/
│   │   │   ├── <broker>/            # e.g. kafka/, rabbitmq/, sqs/ — broker record -> MessageEnvelope
│   │   │   └── ops/ (or web/)       # Operational lifecycle endpoint (HTTP / Actuator / Health)
│   │   └── out/
│   │       └── <broker>/            # e.g. kafka/ — implements ConsumerLifecycleControlPort
│   └── config/                      # Composition root: DI/wiring, broker config, properties
└── src/test/<root>/
    ├── architecture/                # Architecture & convention fitness tests
    ├── observability/               # Trace context propagation & observability contract tests
    ├── fixture/                     # Shared test data builders (Object Mother)
    └── <layer>/                     # Unit tests + broker container integration tests
```

### Dependency & Isolation Rules (Enforced Automatically in CI)

1. **Strict Hexagonal direction**: `config` -> `adapter.*` -> `application` -> `domain`. No reverse dependencies.
2. **No adapter shortcut**: `adapter.in.*` must never import `adapter.out.*` directly; all outbound calls pass through `application.port.out.*`.
3. **Framework & broker isolation**: `domain` and `application` must never import any web/DI framework (Spring, Quarkus, NestJS, FastAPI) or any broker SDK (Kafka, RabbitMQ/AMQP, AWS SQS, Pub/Sub).
4. **Observability facade exception**: `application` may depend on vendor-neutral observability facades (e.g., Micrometer/SLF4J in Java, OpenTelemetry API in Go/TS/Python) inside orchestration/observability packages only.

---

## 5. Core Interfaces, Broker-Neutral Envelope & ETL Extension Seam

### 5.1 Broker-Neutral `MessageEnvelope<T>`

`MessageEnvelope<T>` replaces broker-specific fields (`topic`, `partition`, `offset`, `key`) with universal messaging fields:

| Field | Type | Required | Kafka | RabbitMQ | AWS SQS |
|---|---|---|---|---|---|
| `messageId` | `String` | Yes (non-blank) | Header `message-id` or `{topic}-{partition}-{offset}` | `messageProperties.messageId` or `deliveryTag` | `MessageId` |
| `consumerId` | `String` | Yes (non-blank) | Listener ID | Listener ID | Listener ID |
| `source` | `String` | Yes (non-blank) | Topic name | Queue name | Queue name |
| `routingKey` | `String` | Nullable | Record key | Routing key | `MessageGroupId` |
| `headers` | `Map<String, String>` | Yes (immutable, default empty) | Record headers (UTF-8) | AMQP headers | `MessageAttributes` |
| `attributes` | `Map<String, String>` | Yes (immutable, default empty) | `kafka.partition`, `kafka.offset` | `amqp.deliveryTag`, `amqp.exchange` | `sqs.receiptHandle`, `sqs.receiveCount` |
| `receivedAt` | `Instant` / UTC timestamp | Yes (non-null) | Receive time at adapter edge | Receive time at adapter edge | Receive time at adapter edge |
| `payload` | `T` | Yes (non-null, immutable) | Deserialized value | Deserialized body | Deserialized body |

**Boundary rule**: Business logic (`MessageProcessor<T>`) reads `payload`, `messageId`, `routingKey`, and `headers`. It must **not** access `envelope.attributes()` (enforced by architecture lint) so business logic never silently couples to broker-specific metadata. `attributes` exists solely for adapter diagnostics and the canonical log line.

### 5.2 Core Ports & Error Classification

Interfaces are written below in language-neutral pseudocode. Each stack maps return types to its native execution model (e.g., `ProcessingOutcome` for blocking/virtual threads, `Mono<ProcessingOutcome>` for Reactor, `Uni<ProcessingOutcome>` for Quarkus Mutiny, `Promise<ProcessingOutcome>` for TypeScript, `(ProcessingOutcome, error)` for Go):

```text
interface MessageProcessor<T>:
    process(envelope: MessageEnvelope<T>) -> Result<ProcessingOutcome>

interface ConsumeMessageUseCase<T>:
    consume(envelope: MessageEnvelope<T>) -> Result<ProcessingOutcome>

interface ConsumerLifecycleUseCase:
    start(consumerId: String)
    stop(consumerId: String)
    pause(consumerId: String)
    resume(consumerId: String)
    status(consumerId: String) -> ConsumerStatus
    statuses() -> List<ConsumerStatus>

interface ConsumerLifecycleControlPort:
    # Same operations as ConsumerLifecycleUseCase; implemented per broker adapter
```

#### Error Taxonomy & Native Broker Execution

Core/processor classifies outcomes only; the broker adapter executes native delivery semantics:

| Core Outcome / Error | Meaning | Kafka Adapter | RabbitMQ Adapter | AWS SQS Adapter |
|---|---|---|---|---|
| `ProcessingOutcome.SUCCESS` | Handled cleanly | Commit offset | `basicAck` | `DeleteMessage` |
| `RetryableProcessingError` (or unhandled runtime error) | Transient failure (timeout, 5xx, DB lock) | Native backoff retry -> `{source}-dlq`/`-dlt` after `maxAttempts` | Reject/requeue to TTL retry queue or DLX retry policy | Leave un-deleted (visibility timeout + `maxReceiveCount` redrive to DLQ) |
| `NonRetryableProcessingError` (or deserialization poison pill) | Permanent failure (invalid business data, malformed payload) | Skip retries; publish immediately to `{source}-dlq`/`-dlt` | `basicReject(requeue=false)` -> DLX | Explicit send to configured DLQ + `DeleteMessage` |

### 5.3 ETL / Bulk-Write Extension Seam (Optional Opt-In)

Single-message processing (`MessageProcessor<T>`) is the default for all standard event workflows. For high-throughput ETL or bulk database write workloads that require reducing network/DB round-trips, a service opts into the standard batch contract without breaking Hexagonal boundaries:

```text
interface BatchMessageProcessor<T>:
    processBatch(envelopes: List<MessageEnvelope<T>>) -> Result<BatchProcessingResult>

record BatchProcessingResult(
    succeededIds: Set<String>,
    retryableFailures: Map<String, Error>,
    nonRetryableFailures: Map<String, Error>
)
```

#### Broker Partial-Failure Semantics (Especially Kafka)

Because **Kafka commits a single cumulative offset per partition**, a Kafka batch adapter cannot skip failed records (e.g., messages 51–60 out of 100) while keeping them in the original partition. Any Kafka batch adapter implementing this seam must explicitly choose one of two documented modes according to workload SLA:

1. **`NON_BLOCKING_ROUTE` (Default for ETL / bulk write)**:
   - Persist succeeded items (1–50 and 61–100).
   - Publish failed items (51–60) to `{source}-retry` (`retryableFailures`) or `{source}-dlq` (`nonRetryableFailures`) and confirm publish success **before** committing offset 100.
   - Result: No partition blocking, no reprocessing of 61–100, no message loss. Trade-off: relaxes strict ordering for 51–60 (mitigated in ETL via idempotent upserts + version/timestamp checks).
2. **`STRICT_ORDER_SEEK` (For strict stateful ordering)**:
   - Commit up to offset 50 and seek back to the first failed index (51).
   - Result: Preserves strict partition order. Trade-off: blocks the partition during retry and redelivers 61–100 (requires 100% idempotent writes).

For SQS (`BatchItemFailure` response) and RabbitMQ (per-delivery `basicAck`/`basicNack`), partial failures map natively per `messageId`.

*YAGNI note for reference samples*: Single-message (`MessageProcessor<T>`) is the active implementation in the template; do **not** commit unused dead `BatchMessageProcessor` classes into starter repos until a concrete service opts in.

### 5.4 Delivery Resilience: Idempotency, Tolerant Reader & DLQ Triage Metadata

1. **Idempotency contract (At-Least-Once safety)**: Every supported broker delivers at-least-once across retries, rebalances, and redeliveries. `MessageProcessor<T>` implementations MUST be idempotent and derive their `idempotencyKey` from a stable business key in `payload` or `headers["idempotency-key"]` — never from volatile broker delivery handles (`sqs.receiptHandle`, `amqp.deliveryTag`).
2. **Tolerant Reader deserialization**: Inbound adapter deserializers MUST ignore unknown fields by default (e.g., Jackson `FAIL_ON_UNKNOWN_PROPERTIES = false`, Go default `json.Unmarshal`, TypeScript non-strict schema parsing) so additive upstream producer changes never trigger poison-pill DLQ storms.
3. **Standard DLQ Triage Headers**: Whenever an adapter routes a message to a dead-letter destination, it MUST attach standard diagnostic headers so operators and replay tools can triage and re-drive messages safely:
   - `dlq.original-source` — original topic/queue name (`envelope.source`)
   - `dlq.consumer-id` — consumer that failed (`envelope.consumerId`)
   - `dlq.error-type` — exception/error class name (no secrets/raw payload)
   - `dlq.failed-at` — UTC ISO-8601 failure timestamp
   - `traceparent` — preserved W3C trace context for linking back to the failing trace

---

## 6. Observability & Operational Control Standard

### 6.1 Broker-Neutral Golden Metrics

All metrics are emitted via the stack's neutral metrics facade (Micrometer, OpenTelemetry Metrics, Prometheus client) using constants from `MetricNames`:

| Metric | Type | Allowed Tags | Meaning |
|---|---|---|---|
| `consumer.messages.processed` | Counter | `consumer`, `broker`, `outcome` | Incremented once per delivery attempt (`SUCCESS`, `RETRYABLE_FAILURE`, `NON_RETRYABLE_FAILURE`) |
| `consumer.processing.duration` | Timer / Histogram | `consumer`, `broker` | Duration of each processing attempt |
| `consumer.messages.retried` | Counter | `consumer`, `broker` | Incremented once per broker retry attempt |
| `consumer.messages.dead_letter` | Counter | `consumer`, `broker` | Incremented once per message routed to DLQ/DLT/DLX |
| `consumer.batch.size` *(ETL opt-in)* | DistributionSummary / Histogram | `consumer`, `broker` | Number of messages per batch |
| `consumer.batch.duration` *(ETL opt-in)* | Timer / Histogram | `consumer`, `broker` | Duration of each batch execution |

**Cardinality guardrail**: High-cardinality values (`messageId`, `routingKey`, `userId`, raw error messages) are **strictly forbidden** as metric tags (verified by `ObservabilityContractTest`).

### 6.2 Distributed Tracing (OpenTelemetry)

- **Context propagation**: Extract W3C `traceparent` / `tracestate` from `MessageEnvelope.headers` at the inbound adapter edge and propagate across async/concurrency boundaries.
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

### 6.3 Canonical Log Lines (1 Wide Line per Message Attempt)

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
- **Trace correlation**: `traceId` and `spanId` are injected automatically by the stack's OTel/logging bridge (e.g., MDC in JVM, context logger in Go/TS).
- **Privacy guardrail**: Raw `payload` and PII/secrets must **never** be logged by default.
- **No scattered processor logs**: `MessageProcessor` implementations must not instantiate their own loggers (enforced by architecture lint) to guarantee 1 canonical line per attempt.

### 6.4 Operational Control, Health Probes & Graceful Shutdown

Every service exposes a consistent runtime lifecycle control surface backed by `ConsumerLifecycleUseCase` -> `ConsumerLifecycleControlPort`:
- `GET /ops/consumers` (e.g., `/actuator/consumers` in Spring Boot, `/q/consumers` in Quarkus) — list status of all registered consumers.
- `GET /ops/consumers/{consumerId}` — get status of a single consumer (`404` if unknown).
- `POST /ops/consumers/{consumerId}/{START|STOP|PAUSE|RESUME}` — mutate consumer container state (`404` if unknown).
- **Security boundary**: Management/ops endpoints must be isolated on a separate internal port and/or protected by authentication/authorization before production deployment.

#### Health Probe Separation (Liveness vs Readiness)
- **Liveness**: Reflects process/runtime liveness only. An operator intentionally calling `PAUSE` or `STOP` via the ops endpoint MUST NOT fail the Liveness probe (otherwise Kubernetes restarts the pod and undoes the pause).
- **Readiness**: Reflects ability to accept/process traffic (broker connectivity initialized). Individual poison-pill failures MUST NOT fail Readiness and take down a healthy pod.

#### Graceful Shutdown & In-Flight Drain
On `SIGTERM` (rolling deployment, scale-in, node drain), the runtime and broker adapter MUST execute a deterministic 3-step shutdown:
1. **Stop intake first**: Pause/stop polling new messages from the broker immediately.
2. **Drain in-flight work**: Wait for currently executing messages to complete and ack/commit up to a bounded `shutdown-timeout`.
3. **Respect timeout budgets**: Configure `shutdown-timeout` strictly shorter than Kubernetes `terminationGracePeriodSeconds` (leaving headroom for final commit/flush) and shorter than broker redelivery timeouts (Kafka `max.poll.interval.ms`, SQS `VisibilityTimeout`).

### 6.5 Secrets & Credential Management

Consumer services routinely handle sensitive credentials (Kafka SASL/JAAS passwords, OAuth2/OIDC tokens, TLS keystores/truststores, RabbitMQ credentials, AWS IAM/SQS credentials, downstream API keys). Every repository following this blueprint enforces five rules:

1. **Zero secrets in source control**: Never commit real credentials, tokens, certificates, or private keys in config files (`application.yml`, `.env`, Dockerfiles, test fixtures, or Git history). Commit only `.env.example` with non-secret placeholder keys; keep `.env` in `.gitignore`.
2. **Prefer short-lived (ephemeral) credentials**: Prefer short-lived, auto-refreshing credentials over static long-lived passwords or API keys — e.g., workload identity / OIDC (AWS STS/IRSA for SQS), Kafka `OAUTHBEARER` short-lived tokens, Vault dynamic leased credentials, or short-lived mTLS certificates. Broker adapters and HTTP/DB clients MUST support seamless in-process credential refresh before lease expiry (without requiring a pod restart or dropping in-flight messages).
3. **Runtime-only injection**: Inject bootstrap/fallback secrets at deploy/runtime via environment variables or an external secret store mounted at runtime (HashiCorp Vault, AWS/GCP Secret Manager, Kubernetes External Secrets). Config files reference placeholders only (e.g., `${BROKER_PASSWORD:}`).
4. **Log & telemetry redaction**: Canonical Log Lines, exception messages, and trace attributes must never include secret values, credential headers (`Authorization`, `X-Api-Key`, `Cookie`, `Set-Cookie`, `sasl.jaas.config`), or raw `payload`. Inbound adapters must avoid copying sensitive transport credentials into `MessageEnvelope.headers` or `attributes`.
5. **Automated secret scanning & rotation readiness**: Run secret scanning (`gitleaks` or equivalent) in pre-commit / CI, and support zero-rebuild rotation for any remaining static credentials.

---

## 7. AI Agent Guidelines, Computational Guardrails & Scaffolding

### 7.1 Documentation Structure for Agents

1. **`AGENTS.md`** (root entrypoint): Concise repository map, naming conventions, Git workflow & commit convention, non-negotiable architectural invariants, single verification command, and links to the two playbooks.
   - **Branch workflow (Gitflow)**:
     - Long-lived branches: `main` (production releases only) and `develop` (integration branch).
     - Short-lived branches: `feature/<kebab-case>` (branch from `develop`, merge back to `develop` via PR/MR), `release/<semver>` (branch from `develop`, merge to `main` + back-merge to `develop`), and `hotfix/<kebab-case>` (branch from `main`, merge to `main` + `develop`).
     - **Agent rule**: Never commit or force-push directly to `main` or `develop`; always work on a `feature/*` or `hotfix/*` branch and open a PR/MR.
   - **Commit convention (Conventional Commits)**:
     - Format: `<type>(<scope>): <imperative summary>` (e.g., `feat(order-created): add order consumer processor`, `fix(kafka): commit offset only after dlt publish`, `refactor(domain): make message envelope broker-neutral`).
     - Allowed types: `feat`, `fix`, `refactor`, `test`, `docs`, `chore`, `perf`, `ci`, `build`. Breaking changes use `!` (e.g., `feat(domain)!: ...`) or a `BREAKING CHANGE:` footer.
2. **`docs/agent-guides/add-business-logic.md`**: Step-by-step recipe for contributing a new consumer feature:
   - Run `./scripts/scaffold-consumer.sh <feature-name>` to scaffold files from the living `sample/` slice.
   - Define immutable payload type and any outbound ports (`application/port/out/`).
   - Implement `MessageProcessor<Payload>` (follow the stack's concurrency rules; classify `Retryable` vs `NonRetryable`; no raw payload logging).
   - Wire dependencies in `config/` and bind inbound adapter.
   - Write unit tests (grouped per scenario, Arrange-Act-Assert, shared `fixture`) and container integration test.
   - Run the full computational verification gate.
3. **`docs/agent-guides/swap-broker-adapter.md`**: Step-by-step recipe for switching or adding a broker (e.g., Kafka -> RabbitMQ or SQS):
   - **Untouched core**: `domain/`, `application/` (`MessageProcessor`, `ConsumeMessageUseCase`, `ConsumerOrchestrationService`, `MetricNames`).
   - **Replace/implement 3 components**:
     1. `adapter/in/<broker>/`: Map broker record -> `MessageEnvelope<T>`, extract W3C `traceparent`, call `ConsumeMessageUseCase`, map outcomes & deserialization failures to native retry/DLQ, and emit `retried`/`dead_letter` metrics with `broker=<name>`.
     2. `adapter/out/<broker>/`: Implement `ConsumerLifecycleControlPort` wrapping the broker's native container registry.
     3. `config/<Broker>ConsumerConfig`: Wire container factory, native backoff/DLQ, and typed configuration properties.
   - Swap broker dependency in build file, update container integration test to the target broker, and verify all architecture + observability contract tests pass.
   - Include the ETL/bulk-write opt-in checklist (`BatchMessageProcessor<T>`, Kafka `NON_BLOCKING_ROUTE` vs `STRICT_ORDER_SEEK`, OTel Span Links).

### 7.2 Computational Feedback (Fail-Fast Guardrails)

Rules that can be checked mechanically MUST be enforced in CI using each stack's native tooling (Java: ArchUnit + JUnit; TypeScript: `dependency-cruiser` + ESLint + Vitest; Go: `go-arch-lint` + `go test`; Python: `import-linter` + `pytest`):

| Guardrail Category | What It Enforces |
|---|---|
| **Hexagonal & Broker Isolation** | Layer dependency direction; no `adapter.in` -> `adapter.out`; bans all framework and broker SDK imports (Kafka, RabbitMQ, SQS, Pub/Sub) from `domain` and `application` |
| **Business Logic Conventions** | Every `MessageProcessor` implementation resides in `application`; `MessageProcessor` implementations must not instantiate loggers directly; `MessageProcessor` implementations (any `application` code outside orchestration/logging) must not call `MessageEnvelope.attributes()`; `domain/model` types are immutable |
| **Observability Contract** | Verifies every emitted consumer metric uses constants from `MetricNames` with only allowed low-cardinality tags (`consumer`, `broker`, `outcome`), and verifies `ConsumerOrchestrationService` emits **exactly 1 Canonical Log Line** per delivery attempt containing required fields and excluding raw payload |
| **Trace Propagation** | Verifies W3C `traceparent` context propagates intact from adapter edge into `MessageProcessor` |
| **Secret Hygiene** | Pre-commit / CI secret scanning (`gitleaks` or equivalent) blocks committed credentials; `ObservabilityContractTest` asserts sensitive headers and raw payloads are excluded from canonical logs |
| **Git & Commit Hygiene** | Language-agnostic commit-msg validator (`scripts/validate-commit-msg.sh` wired into `.githooks/commit-msg` and CI, or `commitlint` in JS repos) enforces Conventional Commits format; automated test verifies valid/invalid commit messages; branch protection enforces Gitflow (no direct pushes to `main` / `develop`) |
| **Stack-Specific Runtime Guards** *(optional per stack)* | E.g., BlockHound when using reactive JVM runtimes; `-race` detector in Go; strict type checking in TypeScript |

### 7.3 Sample-Based Scaffolding (`scripts/scaffold-consumer.sh`)

To eliminate agent hallucination when creating a new consumer slice **without** incurring template-drift maintenance:

- `scripts/scaffold-consumer.sh <kebab-case-name>` scaffolds a new consumer slice by copying and renaming the living `sample/` slice (`SamplePayload`, `SampleMessageProcessor`, `Sample<Broker>ListenerAdapter`, and their unit test + fixture skeletons) into `application/<feature>/` and `adapter/in/<broker>/`, printing the remaining wiring steps in `config/` and configuration files.
- Because `sample/` is compiled and tested in CI on every commit, the scaffold source cannot drift out of sync with the real architecture.
- An automated smoke test (`ScaffoldConsumerScriptTest` or equivalent in other stacks) invokes `scripts/scaffold-consumer.sh` against a temporary workspace copy during the standard test run and verifies all expected files are generated with valid names and zero leftover `Sample` references.

---

## 8. Reference Sample Implementation Scope (Current Java / Spring Boot Repo)

The current repository (`template-spring-batch-consumer-reactive`, planned rename: `template-batch-consumer`) will be refactored as the **first reference implementation** of this blueprint (retaining its existing Java 21 / Spring Boot / Reactive runtime as a stack-specific choice):

1. **Broker-neutral `MessageEnvelope<T>`**: Replace `(consumerId, topic, partition, offset, key, payload)` with `(messageId, consumerId, source, routingKey, headers, attributes, receivedAt, payload)` with immutable defensive copies for `headers` and `attributes`.
2. **Broker-neutral metrics & Canonical Log Line**:
   - Rename `MetricNames.MESSAGES_DLT` -> `MetricNames.MESSAGES_DEAD_LETTER` (`consumer.messages.dead_letter`) and add `MetricNames.TAG_BROKER` (`broker`).
   - Update `ConsumerOrchestrationService` to accept `brokerName`, tag metrics with `broker`, and emit **1 structured Canonical Log Line** per delivery attempt (`INFO` / `WARN` / `ERROR`, excluding raw payload).
   - Update `KafkaConsumerConfig` to tag `retried` and `dead_letter` metrics with `broker="kafka"`.
3. **Update Kafka sample adapter & resilience defaults**:
   - Update `SampleKafkaListenerAdapter` to construct the broker-neutral `MessageEnvelope<SamplePayload>` (populating `messageId`, `source`, `routingKey`, `headers`, `attributes` with `kafka.partition`/`kafka.offset`, and `receivedAt`).
   - Ensure Jackson deserialization ignores unknown properties (Tolerant Reader), `DeadLetterPublishingRecoverer` attaches standard `dlq.*` triage headers, and `application.yml` configures graceful shutdown (`server.shutdown: graceful`, `spring.lifecycle.timeout-per-shutdown-phase`).
4. **Add Computational Guardrails**:
   - Expand `HexagonalArchitectureTest` to ban RabbitMQ (`com.rabbitmq..`, `org.springframework.amqp..`) and AWS SQS (`software.amazon.awssdk..`, `io.awspring..`) from `domain`/`application`.
   - Add `BusinessLogicConventionsTest` and `ObservabilityContractTest`.
   - Keep `BlockHoundGuardTest` (stack-specific reactive guard) and `OtelContextPropagationTest` green.
5. **Add Agent Guidelines, Secrets Hygiene, Commit Check & Scaffolding**:
   - Add `AGENTS.md`, `docs/agent-guides/add-business-logic.md`, `docs/agent-guides/swap-broker-adapter.md`.
   - Add `.env.example` (and ensure `.gitignore` ignores `.env` / local secret files) documenting env-var injection for broker credentials.
   - Add `scripts/validate-commit-msg.sh` + `.githooks/commit-msg` (zero-external-dependency Conventional Commits validator, enabled via `git config core.hooksPath .githooks`) + `CommitMessageConventionTest` verifying valid/invalid commit messages in `./mvnw test`.
   - Add `scripts/scaffold-consumer.sh` + `ScaffoldConsumerScriptTest`.
   - Update `README.md` and `CLAUDE.md` to position this repo as the Spring Boot reference implementation of the `template-batch-consumer` blueprint.
6. **Verify end-to-end**: Run full `./mvnw test` (unit, ArchUnit, BlockHound, observability contract, OTel propagation, script smoke test, Testcontainers Kafka integration) and confirm all checks pass.

---

## 9. Decision Log & Future Considerations

1. **Language- & Runtime-Agnostic Blueprint First**:
   - Keeping Spring Boot / Reactor strictly inside Section 8 (Reference Sample) ensures future stacks (Quarkus, Go, TypeScript, Python) can adopt the exact same naming, Hexagonal boundaries, observability contract, and agent playbooks without inheriting JVM- or Reactor-specific concepts.
2. **Approach 1 (Single-Module Hexagonal + Broker-Neutral Envelope) over Approach 2 (Multi-Module SPI)**:
   - Chosen because 1 service = 1 broker does not justify multi-module build boilerplate, and single-module Hexagonal with automated fitness tests ports cleanly across languages.
3. **Future Consideration — Approach 3 (Framework / Sidecar Abstraction such as Spring Cloud Stream or Dapr)**:
   - Deferred for now because it couples the blueprint to a specific runtime/sidecar and obscures broker-native retry/DLQ/backpressure tuning in production.
   - **Revisit trigger**: If the organization standardizes on a unified sidecar mesh (e.g., Dapr across Kubernetes clusters) or needs runtime broker switching across dozens of polyglot services without writing per-broker adapters.
4. **Sample-Based Scaffolding Script over Dedicated NestJS-Style CLI**:
   - Chosen to capture the low-hallucination benefit of single-command scaffolding while avoiding template drift and AST-maintenance overhead across multiple languages.
   - **Revisit trigger**: If a dedicated platform team maintains >10 consumer templates/month across multiple teams and needs automated AST wiring into config files.
5. **Core Classifies, Broker Adapter Executes Retry/DLQ**:
   - Avoids fighting broker-native durability guarantees (SQS visibility timeout/redrive, RabbitMQ DLX, Kafka `DefaultErrorHandler`) and prevents in-memory retry loss on pod restarts.
6. **Canonical Log Lines over Multi-Line Lifecycle Logging**:
   - Reduces log storage volume and eliminates noise in high-throughput production consumers while enabling single-query aggregation and incident discovery.
