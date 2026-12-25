# Cloud-Agnostic Short-Lived Credential Rotation — Design Specification

Date: 2026-12-26
Status: Approved

## 1. Purpose & Requirements

This specification defines a cloud-agnostic, zero-restart short-lived credential rotation capability for `template-spring-batch-consumer-reactive`.

1. **Zero vendor lock-in & zero new Maven dependencies**: Works uniformly with AWS Secrets Manager, HashiCorp Vault, GCP Secret Manager, Azure Key Vault, and DigitalOcean via standard runtime delivery (mounted secret files or local HTTP sidecars) using only JDK 21, Reactor, Spring WebFlux (`WebClient`), Spring Kafka, Jackson 3, and Micrometer already in `pom.xml`.
2. **Resilient auto-handling without pod restart**: Supports proactive refresh before expiry and reactive single-flight auth-retry self-healing (analogous to `aws-secretsmanager-jdbc`) for DB/HTTP clients, plus `OAUTHBEARER` token refresh and graceful container recycle for Kafka SASL/SCRAM credentials.
3. **Strict architectural & reactive compliance**: Preserves all `AGENTS.md` hexagonal invariants (`HexagonalArchitectureTest`, `BusinessLogicConventionsTest`, `ObservabilityContractTest`) and BlockHound non-blocking rules (`BlockHoundGuardTest`).

## 2. Architecture & Components (Option 1 + Graceful Kafka Recycle)

```mermaid
flowchart LR
    subgraph External["External Secret Delivery (Cloud-Agnostic)"]
        CSI["Mounted Secret Files<br/>(K8s CSI / Vault Agent / Dev)"]
        Agent["Local HTTP Sidecar<br/>(Vault / AWS / GCP Agent)"]
    end

    subgraph AdapterOut["adapter.out.secret"]
        FileAdp["MountedFileCredentialAdapter<br/>(boundedElastic + SHA-256 + AtomicReference)"]
        HttpAdp["LocalHttpCredentialAdapter<br/>(WebClient + TTL Pre-Refresh + Jitter)"]
        NoopAdp["NoOpCredentialAdapter<br/>(Default mode=none)"]
    end

    subgraph AppPort["application.port.out & application.service"]
        Port["CredentialProviderPort<br/>- current(name): Mono<br/>- forceRefresh(name): Mono<br/>- rotations(name): Flux"]
        RetryOp["CredentialAuthRetryOperator<br/>(Reactive Self-Healing)"]
    end

    subgraph Consumers["adapter.out.kafka & config"]
        Coord["KafkaCredentialRotationCoordinator<br/>(Graceful Recycle / OAUTHBEARER)"]
        Config["CredentialConfig & CredentialProperties"]
    end

    CSI --> FileAdp
    Agent --> HttpAdp
    FileAdp -.implements.-> Port
    HttpAdp -.implements.-> Port
    NoopAdp -.implements.-> Port
    RetryOp --> Port
    Coord --> Port
    Config --> FileAdp
    Config --> HttpAdp
    Config --> Coord
```

### 2.1 Application Port & Value Objects (`application.port.out` & `application.service`)

Keeping credential contracts in `application.port.out` (rather than `domain.model`) keeps `domain` pure from infrastructure concerns and allows `Mono`/`Flux` signatures permitted by `HexagonalArchitectureTest`.

- **`SecretValue`**: Immutable wrapper around a secret string. Overrides `toString()` to return `"[REDACTED]"` so secrets never leak in Canonical Log Lines or exception messages. Uses constant-time `MessageDigest.isEqual` in `equals`.
- **`CredentialLease`**: Immutable record `(String secretName, Map<String, SecretValue> values, String version, Instant loadedAt, Instant expiresAt)` with defensive `Map.copyOf` and redacted `toString()`.
- **`CredentialRotationEvent`**: Immutable record `(String secretName, String previousVersion, String currentVersion, Instant rotatedAt)`.
- **`CredentialProviderPort`**:
  - `Mono<CredentialLease> current(String secretName)` — Lock-free read from in-memory `AtomicReference` (never blocks caller Reactor threads).
  - `Mono<CredentialLease> forceRefresh(String secretName)` — On-demand single-flight refresh with short cooldown; deduplicates concurrent callers into one underlying load.
  - `Flux<CredentialRotationEvent> rotations(String secretName)` — Multicast stream emitting an event whenever a secret's content checksum/version changes.
- **`CredentialAuthRetryOperator`** (`application.service`): Pure Reactor helper executing `port.current(name).flatMap(action)` and, if `isAuthError.test(error)` matches (e.g., HTTP `401` or DB SQLState `28P01`), calling `port.forceRefresh(name).flatMap(action)` at most once.

### 2.2 Dual Zero-Dependency Adapters (`adapter.out.secret`)

1. **`MountedFileCredentialAdapter`** (`mode=file`):
   - Reads either a Kubernetes CSI / ConfigTree directory (`<baseDir>/<secretName>/<key>`) or a JSON file (`<baseDir>/<secretName>.json`).
   - Offloads all file I/O to `Schedulers.boundedElastic()` so Reactor parallel/Netty threads remain 100% BlockHound-clean.
   - Polls on a configurable interval with random **Jitter** to detect atomic symlink swaps (`..data` in Kubernetes) and computes SHA-256 over sorted key-value entries.
   - Updates `AtomicReference<CredentialLease>` and emits `CredentialRotationEvent` only when the checksum changes.
   - Preserves the **last-known-good** `CredentialLease` in memory if a transient read or parse error occurs.
2. **`LocalHttpCredentialAdapter`** (`mode=http`):
   - Uses Spring WebFlux's bundled `WebClient` (Reactor Netty, zero new dependencies) to query localhost sidecar endpoints (Vault Agent, AWS Secrets Manager Agent, GCP sidecar).
   - Schedules proactive pre-refresh at `refreshAtTtlFraction` (default `0.8`) of lease TTL plus random **Jitter** (`jitterFraction`, default `0.1`) to spread load across instances.
   - Supports single-flight `forceRefresh` and preserves **last-known-good** on transient sidecar failures.
3. **`NoOpCredentialAdapter`** (`mode=none`, default):
   - Safe default so local development and existing tests run without requiring mounted secret directories or sidecars.

### 2.3 Kafka Rotation Integration (`adapter.out.kafka` & `config`)

- **`KafkaCredentialRotationCoordinator`**:
  - Subscribes to `credentialProviderPort.rotations(brokerSecretName)` and serializes updates via `concatMap` to prevent overlapping recycles.
  - Executes **Graceful Container Recycle (Option A)**:
    1. `lifecycleControlPort.stop(consumerId)` — stops intake and drains in-flight `Mono` work within `block-timeout-ms` (`20s`) < `shutdownTimeout` (`22s`) without failing Kubernetes Liveness probes.
    2. Applies updated broker configs to `DefaultKafkaConsumerFactory` / `DefaultKafkaProducerFactory` and resets factories so new clients authenticate with rotated credentials.
    3. `lifecycleControlPort.start(consumerId)` — resumes consumption with zero pod restart.
- **`CredentialTokenSupplier`**: Lightweight bridge for Kafka `OAUTHBEARER` callbacks reading the latest token from `CredentialProviderPort` without stopping the listener container.

## 3. Configuration, Observability & Verification

- **Configuration (`CredentialProperties` under `consumer.credentials.*`)**: Typed `@ConfigurationProperties` record with `mode` (`none` | `file` | `http`), `broker-secret-name`, `broker-recycle-on-rotation`, `file.*`, and `http.*` settings. Zero secret values in `application.yml`.
- **Observability (`MetricNames`)**:
  - `consumer.credentials.refreshed` (`consumer`, `broker`, `outcome`)
  - `consumer.credentials.rotated` (`consumer`, `broker`, `outcome`)
  - Uses strictly `MetricNames.ALLOWED_TAGS` — never tags with secret names, versions, or values.
- **Verification**:
  - Unit tests for `SecretValue`, `CredentialLease`, `CredentialAuthRetryOperator`, `MountedFileCredentialAdapter`, `LocalHttpCredentialAdapter`, and `KafkaCredentialRotationCoordinator`.
  - BlockHound tests asserting `current()` and `forceRefresh()` invoked from `Schedulers.parallel()` never trigger `BlockingOperationError`.
  - Existing `HexagonalArchitectureTest`, `BusinessLogicConventionsTest`, `ObservabilityContractTest`, and `ApplicationContextTest` remain green.

## 4. Decision Log (For Future Contributors & AI Agents)

1. **Option 1 (`CredentialProviderPort` + Dual Zero-Dep Adapters) over Config-Only or Demand-Only**:
   - Keeps `domain` pure, lets future outbound adapters (`WebClient`, R2DBC) share one cloud-agnostic port without violating `HexagonalArchitectureTest` (`adapter.out` cannot depend on `config`), and combines proactive rotation with reactive self-healing.
2. **Graceful Container Recycle (Option A) for Kafka SASL/SCRAM alongside `OAUTHBEARER`**:
   - Unlike JDBC pools that open fresh connections frequently, Kafka consumers hold long-lived SASL sessions; graceful `stop` -> factory update/reset -> `start` via `ConsumerLifecycleControlPort` rotates static SASL/SCRAM credentials without pod restarts while honoring the shutdown budget chain.
3. **Include Jitter, Deliberately Omit Circuit Breaker**:
   - Random **Jitter** on proactive refresh/poll intervals is tiny, stateless, and prevents synchronized refresh spikes across pod fleets.
   - A **Circuit Breaker** was intentionally excluded as over-engineering for a base template; **single-flight deduplication + short cooldown + max 1 auth-retry + last-known-good preservation** already prevent refresh storms without risking a pod getting stuck open on stale credentials. Revisit only if a concrete high-fanout service hits strict upstream sidecar rate limits.
