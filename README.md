# template-batch-consumer

Spring Boot 4.1.1 / Java 21 / Reactive **reference implementation** of the language- and broker-agnostic `template-batch-consumer` blueprint (current repository directory: `template-spring-batch-consumer-reactive`).

- Blueprint spec: [`docs/superpowers/specs/2026-12-19-broker-agnostic-consumer-template-design.md`](docs/superpowers/specs/2026-12-19-broker-agnostic-consumer-template-design.md)
- Historical Kafka-only spec: [`docs/superpowers/specs/2026-08-29-hexagonal-kafka-consumer-template-design.md`](docs/superpowers/specs/2026-08-29-hexagonal-kafka-consumer-template-design.md)
- Agent entrypoint & playbooks: [`AGENTS.md`](AGENTS.md) | [`docs/agent-guides/add-business-logic.md`](docs/agent-guides/add-business-logic.md) | [`docs/agent-guides/swap-broker-adapter.md`](docs/agent-guides/swap-broker-adapter.md)

## What It Ships

- Single-module Hexagonal architecture (`domain`, `application`, `adapter.in`, `adapter.out`, `config`) enforced by ArchUnit (`HexagonalArchitectureTest`, `BusinessLogicConventionsTest`).
- Broker-neutral 8-field `MessageEnvelope<T>`: `messageId`, `consumerId`, `source`, `routingKey`, `headers` (immutable, redacted), `attributes` (immutable, broker diagnostics only), `receivedAt`, and `payload`.
- Broker-neutral golden metrics (`MetricNames`), single Canonical Log Line per delivery attempt (`CanonicalLogFormatter`), and OpenTelemetry context propagation (`OtelContextPropagationTest`).
- Retry with exponential backoff, Tolerant Reader Jackson 3 deserialization, poison-pill protection (`ErrorHandlingDeserializer`), and DLQ/DLT triage headers (`dlq.*`).
- Runtime lifecycle control (`PAUSE`, `RESUME`, `STOP`, `START`) via `/actuator/consumers` on isolated management port `8081` (`MANAGEMENT_SERVER_PORT`), Kubernetes liveness/readiness probes, and ascending graceful shutdown timeout ordering.
- Living sample slice + sample-based scaffolding (`scripts/scaffold-consumer.sh`) and zero-dependency Conventional Commits hook (`scripts/validate-commit-msg.sh`).

## Disposable Example Slice

Delete or replace these classes when adapting the template for a real consumer (keep in mind `scripts/scaffold-consumer.sh` and `ScaffoldConsumerScriptTest` copy from `sample/`):

| Class | Package | Purpose |
|---|---|---|
| `SamplePayload` | `application.sample` | Example payload record |
| `SampleMessageProcessor` | `application.sample` | Example `MessageProcessor<SamplePayload>` |
| `SampleKafkaListenerAdapter` | `adapter.in.kafka` | Example `@KafkaListener` adapter (single `.block()` bridge) |
| `SampleConsumerProperties` | `config` | Typed `@ConfigurationProperties(prefix = "consumer.sample")` |
| `SampleFixture` | `fixture` (test) | Shared Object Mother constants/builders |

Everything else (`ConsumerOrchestrationService`, ports, `CanonicalLogFormatter`, `MetricNames`, `KafkaConsumerConfig`, `KafkaListenerLifecycleAdapter`, `ConsumerLifecycleEndpoint`, domain model/exceptions) is reusable template infrastructure.

## Running & Tooling

Always use `./mvnw` (never bare `mvn`).

```bash
# Enable Conventional Commits git hook once per clone
git config core.hooksPath .githooks

# Scaffold a new consumer slice from the living sample
./scripts/scaffold-consumer.sh order-created

# Fast local tests without Docker (includes !*$* to skip JUnit 5 @Nested classes)
./mvnw test -Dtest='!SampleConsumerIntegrationTest,!SampleConsumerIntegrationTest$*'

# Full verification gate (unit + ArchUnit + BlockHound + observability + script smoke tests + Testcontainers Kafka)
./mvnw test

# Run local Kafka and the app (Spring Boot does not auto-load .env)
cp .env.example .env
set -a && source .env && set +a
docker compose up -d
./mvnw spring-boot:run
```

`SampleConsumerIntegrationTest` requires Docker and spins up `apache/kafka:3.9.0` via Testcontainers (expect ~30–90+ seconds).

## Container Image

`Dockerfile` uses a multi-stage **Docker Hardened Images (DHI)** Java 21 build (`dhi.io/eclipse-temurin:21-jdk-debian13-dev` -> `dhi.io/eclipse-temurin:21-debian13`, overridable via `BUILDER_IMAGE` / `RUNTIME_IMAGE` build args for `@sha256:` digest pinning or `-fips` variants). The runtime image has no shell or package manager, copies a read-only `/app/app.jar` (`0444`), runs as numeric non-root UID/GID `65532:65532` (compatible with Kubernetes `runAsNonRoot: true`, `readOnlyRootFilesystem: true`, `allowPrivilegeEscalation: false`, and `capabilities.drop: ["ALL"]`), sets `-XX:MaxRAMPercentage=75.0`, and exposes ports `8080` (application) and `8081` (management/Actuator).

```bash
docker login dhi.io
docker build -t template-batch-consumer:local .
```

## Continuous Integration

`.github/workflows/ci.yml` runs on pushes and pull requests to `master`, `main`, and `develop` with three jobs:

- `commit-lint` (pull requests only): validates every PR commit subject against Conventional Commits using `scripts/validate-commit-msg.sh`.
- `secret-scan`: runs Gitleaks (`gitleaks/gitleaks-action@v2`) over full git history.
- `test`: runs `./mvnw -B test` on JDK 21 (Temurin) with a 15-minute timeout, including Testcontainers Kafka integration tests.

For multi-repository reuse (so adding a new security scan propagates to every derived service repo automatically), migrate these jobs into a dedicated central GitHub Actions reusable workflow repository (`on: workflow_call`) and replace `.github/workflows/ci.yml` with a thin caller.

## Operational Control & Health Probes (Port `8081`)

Actuator endpoints are isolated on `management.server.port` (`8081` by default, overridable via `MANAGEMENT_SERVER_PORT`), separate from application port `8080`. Kubernetes liveness and readiness probes are enabled out of the box.

| Method | Path (port `8081`) | Effect |
|---|---|---|
| `GET` | `/actuator/health/liveness` | Kubernetes liveness probe |
| `GET` | `/actuator/health/readiness` | Kubernetes readiness probe |
| `GET` | `/actuator/prometheus` | Prometheus metrics scrape endpoint |
| `GET` | `/actuator/consumers` | List status of every registered consumer |
| `GET` | `/actuator/consumers/{consumerId}` | Get status of one consumer (`404` if unknown) |
| `POST` | `/actuator/consumers/{consumerId}/{action}` | Apply `PAUSE`, `RESUME`, `STOP`, or `START` (`404` if unknown) |

```bash
# Example operational calls against management port 8081
curl -s http://localhost:8081/actuator/health/readiness
curl -s http://localhost:8081/actuator/consumers
curl -s -X POST http://localhost:8081/actuator/consumers/sample-consumer/PAUSE
```

> **Security caveat:** `management.server.port` isolates Actuator traffic to port `8081` by default, but `/actuator/consumers` write operations still ship with **no authentication**. Keep port `8081` on an internal network and/or protect endpoints with authentication/authorization (for example, Spring Security restricted to operators) before external exposure.

## Metrics

All emitted metrics use constants from `MetricNames` and only allowed low-cardinality tags (`consumer`, `broker`, `outcome`), enforced by `ObservabilityContractTest`:

| Metric | Tags | Meaning |
|---|---|---|
| `consumer.messages.processed` | `consumer`, `broker`, `outcome` | Counter incremented once per delivery attempt (`SUCCESS`, `RETRYABLE_FAILURE`, `NON_RETRYABLE_FAILURE`) |
| `consumer.processing.duration` | `consumer`, `broker` | Timer for each processing attempt |
| `consumer.messages.retried` | `consumer`, `broker` | Counter incremented once per broker retry attempt |
| `consumer.messages.dead_letter` | `consumer`, `broker` | Counter incremented once per message routed to DLQ/DLT |

`consumer.messages.processed` counts **delivery attempts**, not unique messages. For ETL/bulk-write opt-in services, the blueprint reserves `consumer.batch.size` and `consumer.batch.duration` (not emitted by the single-message sample).

## Canonical Log Lines

`ConsumerOrchestrationService` emits **exactly one** wide `camelCase` JSON log line at the completion of each delivery attempt (`SUCCESS` -> `INFO`, `RETRYABLE_FAILURE` -> `WARN`, `NON_RETRYABLE_FAILURE` -> `ERROR`):

```json
{"canonical":true,"consumerId":"sample-consumer","broker":"kafka","source":"sample-events","messageId":"sample-events-2-10482","routingKey":"ORD-2026-9042","outcome":"RETRYABLE_FAILURE","durationMs":312,"errorType":"RetryableProcessingException","errorMessage":"downstream unavailable","attrs":{"kafka.partition":"2","kafka.offset":"10482"}}
```

Raw payloads and headers are excluded from canonical logs (`ObservabilityContractTest`). `MessageProcessor` implementations must not instantiate loggers via `LoggerFactory` (`BusinessLogicConventionsTest`).

## The Single-`.block()` Invariant

Everything downstream of the Kafka listener is reactive (`Mono`). The only allowed blocking handoff is `SampleKafkaListenerAdapter.onMessage`, calling `.block(blockTimeout)` once to bridge Spring Kafka's imperative listener thread. `BlockHoundGuardTest` enforces that blocking calls on non-blocking schedulers fail tests.

## Retry, DLQ/DLT, Tolerant Reader & Graceful Shutdown

Configuration lives under `consumer.sample.*` in `src/main/resources/application.yml`:

```yaml
server:
  shutdown: graceful

spring:
  lifecycle:
    timeout-per-shutdown-phase: 25s

consumer:
  sample:
    id: sample-consumer
    broker: kafka
    source: sample-events
    concurrency: 3
    block-timeout-ms: 20000
    auto-offset-reset: earliest
    retry:
      max-attempts: 3          # retries AFTER the first delivery — 4 total deliveries
      initial-interval-ms: 1000
      multiplier: 2.0
      max-interval-ms: 10000
```

- **Retry vs. DLQ/DLT**: `RetryableProcessingException` (and unhandled errors) retry with exponential backoff up to `max-attempts` retries (4 total deliveries for `max-attempts: 3`), then publish via `DeadLetterPublishingRecoverer` to `{source}-dlt` (Kafka org suffix; blueprint default is `{source}-dlq`, e.g. `sample-events` -> `sample-events-dlt`). `NonRetryableProcessingException` skips retries and routes straight to the DLT.
- **DLQ triage headers**: `KafkaConsumerConfig` attaches `dlq.original-source`, `dlq.consumer-id`, `dlq.error-type` (unwrapping listener/timestamp wrappers while keeping `DeserializationException`), and `dlq.failed-at` (UTC ISO-8601), while preserving `traceparent`.
- **Tolerant Reader & poison-pill safety**: `JsonMapper` disables `DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES` so additive upstream fields do not cause DLQ storms; `ErrorHandlingDeserializer` wraps the Jackson 3 deserializer so malformed payloads flow into the normal error-handler/DLT path instead of wedging the partition.
- **Sensitive header redaction**: `SampleKafkaListenerAdapter` strips `authorization`, `x-api-key`, `cookie`, `set-cookie`, and `sasl.jaas.config` (case-insensitive) before populating `MessageEnvelope.headers`.
- **Graceful shutdown timeout chain**: `block-timeout-ms` (`20s`) < container `shutdownTimeout` (`22s`, `blockTimeoutMs + 2000ms`) < `spring.lifecycle.timeout-per-shutdown-phase` (`25s`) < typical Kubernetes `terminationGracePeriodSeconds` (`30s`).

## Secrets Hygiene

- Never commit real credentials, tokens, certificates, or private keys. `.gitignore` ignores `.env`, `.env.local`, `*.pem`, `*.key`, `*.jks`, and `*.p12`.
- Use `.env.example` (non-secret placeholders only) for local overrides and inject production values at runtime via environment variables or an external secret store (Vault, AWS/GCP Secret Manager, External Secrets).
- Prefer short-lived, auto-refreshing credentials (`OIDC/STS`, Kafka `OAUTHBEARER`, Vault dynamic leases, short-lived mTLS) over static passwords or API keys.
- Run secret scanning (e.g., `gitleaks`) in pre-commit/CI.
