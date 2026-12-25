# AGENTS.md

Spring Boot 4.1.1 / Java 21 / Reactive reference implementation of the language- and broker-agnostic `template-batch-consumer` blueprint (`pom.xml` artifact: `batch-consumer-reactive`; planned repo rename: `template-batch-consumer`).

- Blueprint spec: [`docs/superpowers/specs/2026-12-19-broker-agnostic-consumer-template-design.md`](docs/superpowers/specs/2026-12-19-broker-agnostic-consumer-template-design.md)
- Credential rotation spec: [`docs/superpowers/specs/2026-12-26-cloud-agnostic-credential-rotation-design.md`](docs/superpowers/specs/2026-12-26-cloud-agnostic-credential-rotation-design.md)
- Playbooks: [`docs/agent-guides/add-business-logic.md`](docs/agent-guides/add-business-logic.md) | [`docs/agent-guides/swap-broker-adapter.md`](docs/agent-guides/swap-broker-adapter.md)
- Code conventions & review split: [`CLAUDE.md`](CLAUDE.md)

## Repository Map

| Path | Responsibility |
|---|---|
| `src/main/java/com/template/batchconsumer/domain/model/` | Pure immutable models (`MessageEnvelope`, `ProcessingOutcome`, `ConsumerStatus`) |
| `src/main/java/com/template/batchconsumer/domain/exception/` | Error taxonomy (`RetryableProcessingException`, `NonRetryableProcessingException`) |
| `src/main/java/com/template/batchconsumer/application/port/in/` | Inbound ports (`MessageProcessor`, `ConsumeMessageUseCase`, `ConsumerLifecycleUseCase`) |
| `src/main/java/com/template/batchconsumer/application/port/out/` | Outbound ports (`ConsumerLifecycleControlPort`, `CredentialProviderPort`, redacted `CredentialLease`/`SecretValue`, plus domain outbound ports) |
| `src/main/java/com/template/batchconsumer/application/service/` | `ConsumerOrchestrationService` (metrics + Canonical Log Line + lifecycle delegation), `CredentialAuthRetryOperator` (single-retry self-healing) |
| `src/main/java/com/template/batchconsumer/application/logging/` | `CanonicalLogFormatter` (zero-dependency JSON formatter) |
| `src/main/java/com/template/batchconsumer/application/metrics/` | `MetricNames` (single source of truth for metric and tag names) |
| `src/main/java/com/template/batchconsumer/application/sample/` | Disposable living example slice (`SamplePayload`, `SampleMessageProcessor`) |
| `src/main/java/com/template/batchconsumer/adapter/in/kafka/` | Inbound Kafka listener (`SampleKafkaListenerAdapter`) |
| `src/main/java/com/template/batchconsumer/adapter/in/web/` | Actuator endpoint (`ConsumerLifecycleEndpoint` at `/actuator/consumers`) |
| `src/main/java/com/template/batchconsumer/adapter/out/kafka/` | Outbound lifecycle & rotation adapters (`KafkaListenerLifecycleAdapter`, `KafkaCredentialRotationCoordinator`, `CredentialTokenSupplier`) |
| `src/main/java/com/template/batchconsumer/adapter/out/secret/` | Cloud-agnostic zero-dep credential adapters (`MountedFileCredentialAdapter`, `LocalHttpCredentialAdapter`, `NoOpCredentialAdapter`) |
| `src/main/java/com/template/batchconsumer/config/` | Composition root (`ApplicationConfig`, `KafkaConsumerConfig`, `SampleConsumerProperties`, `CredentialConfig`, `CredentialProperties`) |
| `src/main/resources/application.yml` | Consumer properties, retry/backoff, graceful shutdown, management port (`8081`), K8s probes, Actuator exposure |
| `.github/workflows/ci.yml` | GitHub Actions CI (`commit-lint` on PRs, `secret-scan` via Gitleaks, `test` via `./mvnw -B test`) |
| `Dockerfile`, `.dockerignore` | Multi-stage Docker Hardened Images (`dhi.io/eclipse-temurin` 21 JDK/JRE, `USER 65532:65532`, read-only `/app/app.jar`, ports `8080`/`8081`, requires `docker login dhi.io`) |
| `scripts/` | `scaffold-consumer.sh` (sample-based generator), `validate-commit-msg.sh` |
| `.githooks/commit-msg` | Git hook delegating to `scripts/validate-commit-msg.sh` |
| `docs/agent-guides/` | Task playbooks for adding business logic and swapping brokers |
| `src/test/java/com/template/batchconsumer/` | Unit tests, `architecture/`, `observability/`, `tooling/`, `fixture/`, `adapter/in/kafka/SampleConsumerIntegrationTest.java` |

## Cross-Language Naming Conventions

| Concept | Rule | Example |
|---|---|---|
| Template / service repo | `template-batch-consumer` (or `-<stack>`) / `<domain>-<capability>-consumer` | `order-fulfillment-consumer` |
| Feature / slice | `kebab-case` in config & scripts; compact lowercase Java package segment | `order-created` -> `application.ordercreated` |
| `consumerId` | `kebab-case`, ends with `-consumer` | `sample-consumer` |
| `broker` | Lowercase canonical name (`kafka`, `rabbitmq`, `sqs`, `pubsub`) | `kafka` |
| Dead-letter destination | `{source}-dlq` (`{source}-dlt` when Kafka org convention requires `-dlt`) | `sample-events-dlt` |
| Retry destination (ETL opt-in) | `{source}-retry` | `order-events-retry` |
| Config keys | `consumer.<feature>.{id,broker,source,concurrency,retry.*}` (plus repo-specific `block-timeout-ms`, `auto-offset-reset`) | `consumer.sample.source` |
| Metrics | Dot-separated `lowercase.snake_case` constants in `MetricNames` | `consumer.messages.processed` |
| Canonical log fields | `camelCase` JSON keys defined in `CanonicalLogFormatter` | `consumerId`, `durationMs`, `routingKey` |

## Gitflow & Conventional Commits

- Long-lived branches: `main` (releases) and `develop` (integration). Never commit or force-push directly to `main`, `master`, or `develop`.
- Branch from `develop` as `feature/<kebab-case>` (or `release/<semver>`); branch hotfixes from `main` as `hotfix/<kebab-case>`.
- Commit subject format: `<type>(<optional-scope>)<!>: <summary>` (summary starts with non-whitespace, 2–100 chars; scope starts with ASCII lowercase alphanumeric followed by ASCII lowercase alphanumeric or `._/-`; `Merge ` and `Revert ` subjects allowed).
- Allowed types: `feat|fix|refactor|test|docs|chore|perf|ci|build`.
- Enable the local hook once per clone:

  ```bash
  git config core.hooksPath .githooks
  ```

  Enforced by `scripts/validate-commit-msg.sh` and tested by `CommitMessageConventionTest`.

## Non-Negotiable Invariants

1. **Hexagonal layer direction** (`HexagonalArchitectureTest`): `config` -> `adapter.*` -> `application` -> `domain`. No reverse edges; no `adapter.in` -> `adapter.out` direct access.
2. **Framework & broker isolation** (`HexagonalArchitectureTest`): zero imports of `org.springframework..`, `org.apache.kafka..`, `io.r2dbc..`, `reactor.kafka..`, `com.rabbitmq..`, `org.springframework.amqp..`, `software.amazon.awssdk..`, or `io.awspring..` in `domain` or `application`. `domain` also forbids `io.micrometer..`, `org.slf4j..`, and `reactor..`.
3. **Business logic boundaries** (`BusinessLogicConventionsTest`):
   - Every concrete `MessageProcessor` resides in `application`.
   - `MessageProcessor` implementations must not depend on `LoggerFactory`.
   - `application` classes outside `application.service` and `application.logging` must never access `MessageEnvelope.attributes()` (including method references).
   - All types in `domain.model` are immutable (Java records or only `final` non-static declared fields).
4. **Single Canonical Log Line** (`ObservabilityContractTest`): `ConsumerOrchestrationService` emits exactly 1 `camelCase` JSON line per delivery attempt (`INFO` on `SUCCESS`, `WARN` on `RETRYABLE_FAILURE`, `ERROR` on `NON_RETRYABLE_FAILURE`). Never log raw payload or headers/secrets.
5. **Low-cardinality metrics** (`ObservabilityContractTest`): use `MetricNames` constants (`consumer.messages.processed`, `consumer.processing.duration`, `consumer.messages.retried`, `consumer.messages.dead_letter`) with only `MetricNames.ALLOWED_TAGS` (`consumer`, `broker`, `outcome`).
6. **Single blocking bridge**: by convention `SampleKafkaListenerAdapter.onMessage` holds the sole `.block(blockTimeout)` handoff and downstream code stays non-blocking reactive (`Mono`); `BlockHoundGuardTest` verifies BlockHound detects blocking calls on non-blocking schedulers.
7. **Secrets hygiene & cloud-agnostic rotation**: zero committed secrets, tokens, or private keys; copy `.env.example` to ignored `.env` for local overrides and source/export it into the shell (`set -a && source .env && set +a`), as Spring Boot does not auto-load `.env`. Short-lived credential rotation is provided via `CredentialProviderPort` (`consumer.credentials.mode=none|file|http`) with zero vendor SDK dependencies: `MountedFileCredentialAdapter` (offloaded to `Schedulers.boundedElastic()`) and `LocalHttpCredentialAdapter` (`WebClient` + TTL pre-refresh with jitter). **Design rationale**: Jitter, single-flight deduplication, short cooldown, max 1 auth-retry (`CredentialAuthRetryOperator`), and last-known-good preservation are used by design; a Circuit Breaker was intentionally omitted to avoid over-engineering a template and risking pods getting stuck on stale credentials. Kafka SASL/SCRAM rotates via graceful container recycle (`KafkaCredentialRotationCoordinator`) without failing Liveness probes; `OAUTHBEARER` uses `CredentialTokenSupplier`. Run secret scanning (e.g., `gitleaks`) in pre-commit/CI.
8. **Build & dependency hygiene**: always run `./mvnw` (never bare `mvn`). Never add new dependencies without explicit human approval.
9. **Ops endpoint security**: `management.server.port` is isolated to `8081` (`MANAGEMENT_SERVER_PORT`) by default with Kubernetes liveness/readiness probes enabled; `/actuator/consumers` write actions still ship unauthenticated and require network isolation or auth before external exposure.

## Graceful Shutdown Budget Chain

Keep timeouts strictly ascending so in-flight work finishes before the container or platform force-kills the process:

`block-timeout-ms` (`20s`) < container `shutdownTimeout` (`22s` = `blockTimeoutMs + SHUTDOWN_HEADROOM_MS`, `2_000L`) < `spring.lifecycle.timeout-per-shutdown-phase` (`25s`) < Kubernetes `terminationGracePeriodSeconds` (`30s`).

## Verification Command

```bash
./mvnw test
```

Runs: unit tests, `ApplicationContextTest`, `HexagonalArchitectureTest`, `BusinessLogicConventionsTest`, `BlockHoundGuardTest`, `ObservabilityContractTest`, `OtelContextPropagationTest`, `CommitMessageConventionTest`, `ScaffoldConsumerScriptTest`, and `SampleConsumerIntegrationTest` (requires Docker).

Fast local iteration without Docker (includes `!*$*` to skip JUnit 5 `@Nested` classes under Maven Surefire):

```bash
./mvnw test -Dtest='!SampleConsumerIntegrationTest,!SampleConsumerIntegrationTest$*'
```
