# Cloud-Agnostic Short-Lived Credential Rotation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Implement a cloud-agnostic, zero-dependency, BlockHound-safe short-lived credential rotation capability (mounted files + local HTTP sidecar + reactive auth-retry + graceful Kafka container recycle) conforming to `AGENTS.md` hexagonal invariants.

**Architecture:** Place `CredentialProviderPort` and redacted immutable lease models in `application.port.out`, reactive single-retry self-healing in `application.service`, zero-dependency file/HTTP/no-op adapters in `adapter.out.secret`, Kafka graceful recycle coordination in `adapter.out.kafka`, and typed wiring in `config`.

**Tech Stack:** Java 21, Spring Boot 4.1.1, Reactor / WebFlux (`WebClient`), Spring Kafka, Jackson 3, Micrometer, JUnit 5, ArchUnit, BlockHound (zero new Maven dependencies).

---

### Task 1: Application Port, Redacted Models, Metrics & Self-Healing Operator

**Files:**
- Modify: `src/main/java/com/template/batchconsumer/application/metrics/MetricNames.java`
- Create: `src/main/java/com/template/batchconsumer/application/port/out/SecretValue.java`
- Create: `src/main/java/com/template/batchconsumer/application/port/out/CredentialLease.java`
- Create: `src/main/java/com/template/batchconsumer/application/port/out/CredentialRotationEvent.java`
- Create: `src/main/java/com/template/batchconsumer/application/port/out/CredentialProviderPort.java`
- Create: `src/main/java/com/template/batchconsumer/application/service/CredentialAuthRetryOperator.java`
- Create: `src/test/java/com/template/batchconsumer/fixture/CredentialFixture.java`
- Create: `src/test/java/com/template/batchconsumer/application/port/out/CredentialModelsTest.java`
- Create: `src/test/java/com/template/batchconsumer/application/service/CredentialAuthRetryOperatorTest.java`

- [ ] Add `CREDENTIALS_REFRESHED` and `CREDENTIALS_ROTATED` constants to `MetricNames`.
- [ ] Implement `SecretValue` (redacted `toString()`, constant-time `equals`), `CredentialLease`, `CredentialRotationEvent`, and `CredentialProviderPort`.
- [ ] Implement `CredentialAuthRetryOperator` with single auth-error retry via `forceRefresh`.
- [ ] Write unit tests verifying redaction, immutability, proactive execution, single retry on auth error, and immediate propagation of non-auth errors.
- [ ] Run `./mvnw test -Dtest='CredentialModelsTest,CredentialAuthRetryOperatorTest,HexagonalArchitectureTest,BusinessLogicConventionsTest'`.

### Task 2: Zero-Dependency Secret Adapters (`adapter.out.secret`)

**Files:**
- Create: `src/main/java/com/template/batchconsumer/adapter/out/secret/CredentialCodec.java`
- Create: `src/main/java/com/template/batchconsumer/adapter/out/secret/NoOpCredentialAdapter.java`
- Create: `src/main/java/com/template/batchconsumer/adapter/out/secret/MountedFileCredentialAdapter.java`
- Create: `src/main/java/com/template/batchconsumer/adapter/out/secret/LocalHttpCredentialAdapter.java`
- Create: `src/test/java/com/template/batchconsumer/adapter/out/secret/MountedFileCredentialAdapterTest.java`
- Create: `src/test/java/com/template/batchconsumer/adapter/out/secret/LocalHttpCredentialAdapterTest.java`

- [ ] Implement `CredentialCodec` (SHA-256 deterministic versioning + JSON flat/nested-data parsing).
- [ ] Implement `NoOpCredentialAdapter` for `mode=none`.
- [ ] Implement `MountedFileCredentialAdapter` (directory & JSON file loading, `Schedulers.boundedElastic()` I/O offload, jittered polling, SHA-256 change detection, `AtomicReference` cache, single-flight cooldown `forceRefresh`, last-known-good preservation, Micrometer counter).
- [ ] Implement `LocalHttpCredentialAdapter` (`WebClient`, TTL fraction + jitter proactive pre-refresh, single-flight `forceRefresh`, last-known-good preservation, Micrometer counter).
- [ ] Write unit + BlockHound tests for both adapters (asserting zero `BlockingOperationError` on `Schedulers.parallel()`, rotation events, checksum dedup, single-flight coalescing, and last-known-good preservation).
- [ ] Run `./mvnw test -Dtest='MountedFileCredentialAdapterTest,LocalHttpCredentialAdapterTest,BlockHoundGuardTest'`.

### Task 3: Kafka Graceful Recycle Coordinator & Config Wiring

**Files:**
- Create: `src/main/java/com/template/batchconsumer/adapter/out/kafka/KafkaCredentialRotationCoordinator.java`
- Create: `src/main/java/com/template/batchconsumer/adapter/out/kafka/CredentialTokenSupplier.java`
- Create: `src/main/java/com/template/batchconsumer/config/CredentialProperties.java`
- Create: `src/main/java/com/template/batchconsumer/config/CredentialConfig.java`
- Modify: `src/main/resources/application.yml`
- Create: `src/test/java/com/template/batchconsumer/adapter/out/kafka/KafkaCredentialRotationCoordinatorTest.java`
- Create: `src/test/java/com/template/batchconsumer/config/CredentialConfigTest.java`

- [ ] Implement `KafkaCredentialRotationCoordinator` (serialized `stop` -> factory config update/reset -> `start`, Micrometer `consumer.credentials.rotated` with `ALLOWED_TAGS` only).
- [ ] Implement `CredentialTokenSupplier` for dynamic `OAUTHBEARER` token lookup.
- [ ] Implement `CredentialProperties` and `CredentialConfig`, wiring `mode=none|file|http` and optional broker rotation coordinator.
- [ ] Add `consumer.credentials` defaults (`mode: ${CREDENTIALS_MODE:none}`) to `application.yml`.
- [ ] Write unit tests for coordinator ordering/serialization/metrics and config wiring.
- [ ] Run `./mvnw test -Dtest='KafkaCredentialRotationCoordinatorTest,CredentialConfigTest,ApplicationContextTest'`.

### Task 4: Agent Documentation, Full Verification & Pull Request

**Files:**
- Modify: `AGENTS.md`
- Modify: `docs/agent-guides/swap-broker-adapter.md`

- [ ] Update `AGENTS.md` repository map, invariants, and design rationale link so future agents understand the credential rotation design and why Circuit Breaker was intentionally omitted in favor of Jitter + single-flight + last-known-good.
- [ ] Update `docs/agent-guides/swap-broker-adapter.md` to reference `CredentialProviderPort` and `KafkaCredentialRotationCoordinator`.
- [ ] Run full test suite (`./mvnw test -Dtest='!SampleConsumerIntegrationTest,!SampleConsumerIntegrationTest$*'` and `./mvnw test` if Docker is available).
- [ ] Self-review diff against `CLAUDE.md` mechanical checklist (no duplicated literals, clean test structure, terse comments, zero secrets).
- [ ] Commit using Conventional Commits, push `feature/credential-rotation`, and open GitHub PR via `gh pr create`.
