# CI, Production Readiness, and Testcontainers Hygiene Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Harden `template-spring-batch-consumer-reactive` with GitHub Actions CI + secret scanning, isolated Actuator management port + Kubernetes health probes, a non-root multi-stage `Dockerfile`, Testcontainers `KafkaContainer` cleanup, and broker-agnostic `pom.xml` metadata.

**Architecture:** All changes stay strictly within CI, configuration, packaging, and test infrastructure—zero changes to `domain` or `application` layers and zero new Maven dependencies. Branch from `master` (e.g., `feature/ci-and-production-readiness`) after PR #3 merges (or directly from `master`).

**Tech Stack:** Java 21, Spring Boot 4.1.1 (WebFlux + Actuator + Spring Kafka), Maven Wrapper (`./mvnw`), GitHub Actions, Gitleaks, Docker (Eclipse Temurin 21), Testcontainers `1.20.1` (`org.testcontainers.kafka.KafkaContainer`).

---

## File Map

| Action | Path | Responsibility |
|---|---|---|
| Create | `.github/workflows/ci.yml` | PR commit lint (`validate-commit-msg.sh`), Gitleaks secret scan, and full `./mvnw test` |
| Modify | `src/main/resources/application.yml` | Isolate `management.server.port` (`8081` default) and enable K8s liveness/readiness probes |
| Modify | `src/test/java/com/template/batchconsumer/adapter/in/web/ConsumerLifecycleEndpointHttpTest.java` | Test Actuator on `@LocalManagementPort`, verify port isolation on `@LocalServerPort`, and verify liveness/readiness probes |
| Create | `.dockerignore` | Keep Docker build context small and exclude `.env`, `.git`, `target`, IDE files |
| Create | `Dockerfile` | Multi-stage build (JDK 21 build -> non-root JRE 21 runtime, ports `8080` and `8081`) |
| Modify | `src/test/java/com/template/batchconsumer/adapter/in/kafka/SampleConsumerIntegrationTest.java` | Replace hand-rolled `KafkaTestContainer` with `org.testcontainers.kafka.KafkaContainer` |
| Modify | `pom.xml` | Update `<description>` to reflect broker-agnostic blueprint with Kafka reference slice |
| Modify | `AGENTS.md` | Document `.github/workflows/ci.yml`, `Dockerfile`, and isolated management port `8081` |
| Modify | `README.md` | Document CI checks, Docker build/run, and management port `8081` health/consumer endpoints |

---

### Task 1: Add GitHub Actions CI and Secret Scanning Workflow

**Files:**
- Create: `.github/workflows/ci.yml`

- [ ] **Step 1: Branch from `master`**

```bash
git checkout master && git pull --ff-only origin master && git checkout -b feature/ci-and-production-readiness
```

Expected: Clean branch `feature/ci-and-production-readiness` based on latest `master`.

- [ ] **Step 2: Create `.github/workflows/ci.yml`**

```yaml
name: CI

on:
  pull_request:
    branches: [master, main, develop]
  push:
    branches: [master, main, develop]

permissions:
  contents: read

jobs:
  commit-lint:
    if: github.event_name == 'pull_request'
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Validate Conventional Commits
        run: |
          git log --format=%H "${{ github.event.pull_request.base.sha }}..${{ github.event.pull_request.head.sha }}" | while read -r sha; do
            echo "Checking commit $sha"
            git log -n 1 --format=%B "$sha" | ./scripts/validate-commit-msg.sh -
          done

  secret-scan:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
        with:
          fetch-depth: 0

      - name: Run Gitleaks
        uses: gitleaks/gitleaks-action@v2
        env:
          GITHUB_TOKEN: ${{ secrets.GITHUB_TOKEN }}

  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4

      - name: Set up JDK 21
        uses: actions/setup-java@v4
        with:
          distribution: temurin
          java-version: "21"
          cache: maven

      - name: Run full Maven test suite
        run: ./mvnw -B test
```

- [ ] **Step 3: Validate YAML syntax and commit-validator stdin mode locally**

```bash
python3 -c 'import yaml; yaml.safe_load(open(".github/workflows/ci.yml")); print("YAML_OK")'
printf 'ci(github): add commit lint, secret scan, and test workflow\n' | ./scripts/validate-commit-msg.sh -
```

Expected: `YAML_OK` and exit code `0` from `validate-commit-msg.sh`.

- [ ] **Step 4: Commit**

```bash
git add .github/workflows/ci.yml
git commit -m "ci(github): add commit lint, secret scan, and test workflow"
```

Expected: Commit succeeds via `.githooks/commit-msg`.

---

### Task 2: Isolate Actuator Management Port and Enable Kubernetes Health Probes

**Files:**
- Modify: `src/main/resources/application.yml:26-33`
- Modify: `src/test/java/com/template/batchconsumer/adapter/in/web/ConsumerLifecycleEndpointHttpTest.java:1-82`

- [ ] **Step 1: Update `ConsumerLifecycleEndpointHttpTest.java` with failing tests for port isolation and K8s probes**

Replace `src/test/java/com/template/batchconsumer/adapter/in/web/ConsumerLifecycleEndpointHttpTest.java` with:

```java
package com.template.batchconsumer.adapter.in.web;

import com.template.batchconsumer.fixture.SampleFixture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.reactive.server.WebTestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment = RANDOM_PORT, properties = "management.server.port=0")
@DisplayName("Consumer lifecycle and actuator endpoints (real HTTP)")
class ConsumerLifecycleEndpointHttpTest {
    private static final String CONSUMERS_PATH = "/actuator/consumers";
    private static final String LIVENESS_PATH = "/actuator/health/liveness";
    private static final String READINESS_PATH = "/actuator/health/readiness";
    private static final String STATUS_UP = "UP";

    @LocalServerPort
    private int appPort;

    @LocalManagementPort
    private int managementPort;

    private WebTestClient managementClient;
    private WebTestClient appClient;

    @BeforeEach
    void setUp() {
        managementClient = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + managementPort)
                .build();
        appClient = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + appPort)
                .build();
    }

    @Nested
    @DisplayName("consumer lifecycle endpoint on management port")
    class ConsumerLifecycle {
        @Test
        @DisplayName("GET the consumer list returns 200 with the sample consumer")
        void getConsumersListReturnsOkWithSampleConsumer() {
            managementClient.get().uri(CONSUMERS_PATH)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$[0].consumerId").isEqualTo(SampleFixture.CONSUMER_ID)
                    .jsonPath("$[0].state").exists();
        }

        @Test
        @DisplayName("GET a single known consumer returns 200 with its status")
        void getSingleConsumerStatusReturnsOkWithConsumerId() {
            managementClient.get().uri(CONSUMERS_PATH + "/{id}", SampleFixture.CONSUMER_ID)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.consumerId").isEqualTo(SampleFixture.CONSUMER_ID)
                    .jsonPath("$.state").exists();
        }

        @Test
        @DisplayName("POST an action for a known consumer returns 200")
        void postActionOverHttpReturnsOk() {
            managementClient.post().uri(CONSUMERS_PATH + "/{id}/{action}", SampleFixture.CONSUMER_ID, "RESUME")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("{}")
                    .exchange()
                    .expectStatus().isOk();
        }

        @Test
        @DisplayName("GET an unknown consumer returns 404")
        void getUnknownConsumerIdReturnsNotFound() {
            managementClient.get().uri(CONSUMERS_PATH + "/{id}", SampleFixture.UNKNOWN_CONSUMER_ID)
                    .exchange()
                    .expectStatus().isNotFound();
        }

        @Test
        @DisplayName("POST an action for an unknown consumer returns 404")
        void postActionForUnknownConsumerIdReturnsNotFound() {
            managementClient.post().uri(CONSUMERS_PATH + "/{id}/{action}", SampleFixture.UNKNOWN_CONSUMER_ID, "PAUSE")
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("{}")
                    .exchange()
                    .expectStatus().isNotFound();
        }
    }

    @Nested
    @DisplayName("management port isolation and Kubernetes probes")
    class ManagementPortAndProbes {
        @Test
        @DisplayName("management port is separate from application port and blocks actuator on app port")
        void actuatorIsNotExposedOnApplicationPort() {
            assertThat(managementPort).isNotEqualTo(appPort);

            appClient.get().uri(CONSUMERS_PATH)
                    .exchange()
                    .expectStatus().isNotFound();
        }

        @Test
        @DisplayName("liveness probe returns 200 UP on management port")
        void livenessProbeReturnsUp() {
            managementClient.get().uri(LIVENESS_PATH)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.status").isEqualTo(STATUS_UP);
        }

        @Test
        @DisplayName("readiness probe returns 200 UP on management port")
        void readinessProbeReturnsUp() {
            managementClient.get().uri(READINESS_PATH)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.status").isEqualTo(STATUS_UP);
        }
    }
}
```

- [ ] **Step 2: Run the test to verify the probe tests fail before updating `application.yml`**

```bash
./mvnw test -Dtest='ConsumerLifecycleEndpointHttpTest,ConsumerLifecycleEndpointHttpTest$*'
```

Expected: `livenessProbeReturnsUp` and `readinessProbeReturnsUp` FAIL (HTTP 404 because probes are not enabled yet).

- [ ] **Step 3: Update `src/main/resources/application.yml`**

Update the `management:` block at lines 26–33 of `src/main/resources/application.yml`:

```yaml
management:
  server:
    port: ${MANAGEMENT_SERVER_PORT:8081}
  endpoints:
    web:
      exposure:
        include: health,prometheus,consumers
  endpoint:
    health:
      show-details: always
      probes:
        enabled: true
  health:
    livenessstate:
      enabled: true
    readinessstate:
      enabled: true
```

- [ ] **Step 4: Re-run HTTP and context tests to verify all pass**

```bash
./mvnw test -Dtest='ConsumerLifecycleEndpointHttpTest,ConsumerLifecycleEndpointHttpTest$*,ApplicationContextTest'
```

Expected: `9/9` tests PASS (0 failures, 0 errors, 0 skipped).

- [ ] **Step 5: Commit**

```bash
git add src/main/resources/application.yml src/test/java/com/template/batchconsumer/adapter/in/web/ConsumerLifecycleEndpointHttpTest.java
git commit -m "feat(ops): isolate management port and enable Kubernetes health probes"
```

Expected: Commit succeeds via `.githooks/commit-msg`.

---

### Task 3: Add Multi-Stage Production `Dockerfile` and `.dockerignore`

**Files:**
- Create: `.dockerignore`
- Create: `Dockerfile`

- [ ] **Step 1: Create `.dockerignore`**

```text
.git
.github
.githooks
.idea
.claude
.env
docs
scripts
target
docker-compose.yml
AGENTS.md
CLAUDE.md
README.md
```

- [ ] **Step 2: Create `Dockerfile`**

```dockerfile
FROM eclipse-temurin:21-jdk-jammy AS builder
WORKDIR /workspace

COPY .mvn .mvn
COPY mvnw pom.xml ./
RUN chmod +x mvnw && ./mvnw -B dependency:go-offline

COPY src src
RUN ./mvnw -B -DskipTests package

FROM eclipse-temurin:21-jre-jammy
WORKDIR /app

RUN groupadd --system app && useradd --system --gid app --no-create-home app
COPY --from=builder --chown=app:app /workspace/target/*.jar /app/app.jar

USER app
EXPOSE 8080 8081

ENTRYPOINT ["java", "-XX:MaxRAMPercentage=75.0", "-jar", "/app/app.jar"]
```

- [ ] **Step 3: Verify Docker image builds and runs as non-root `app` user**

```bash
docker build -t template-batch-consumer:local .
docker run --rm --entrypoint id template-batch-consumer:local
```

Expected: Image builds cleanly and `id` prints `uid=...(app) gid=...(app)` (non-root, UID != 0).

- [ ] **Step 4: Remove temporary local test image and commit**

```bash
docker rmi template-batch-consumer:local
git add .dockerignore Dockerfile
git commit -m "build(docker): add non-root multi-stage Java 21 Dockerfile"
```

Expected: Commit succeeds via `.githooks/commit-msg`.

---

### Task 4: Replace Hand-Rolled `KafkaTestContainer` with Testcontainers `KafkaContainer` and Align `pom.xml` Metadata

**Files:**
- Modify: `src/test/java/com/template/batchconsumer/adapter/in/kafka/SampleConsumerIntegrationTest.java:1-62,185-225`
- Modify: `pom.xml:16`

- [ ] **Step 1: Simplify `SampleConsumerIntegrationTest.java` to use `org.testcontainers.kafka.KafkaContainer`**

In `src/test/java/com/template/batchconsumer/adapter/in/kafka/SampleConsumerIntegrationTest.java`:
1. Remove unused imports:
   - `com.github.dockerjava.api.command.InspectContainerResponse`
   - `org.testcontainers.containers.GenericContainer`
   - `org.testcontainers.containers.wait.strategy.Wait`
   - `org.testcontainers.images.builder.Transferable`
   - `org.testcontainers.utility.DockerImageName`
2. Add import:
   - `org.testcontainers.kafka.KafkaContainer`
3. Replace container field declaration:
   ```java
   @Container
   static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:3.9.0");
   ```
4. Delete the entire `private static final class KafkaTestContainer` nested class at the bottom of the file.

- [ ] **Step 2: Update `<description>` in `pom.xml`**

Change line 16 of `pom.xml` from:

```xml
    <description>Hexagonal reactive Kafka consumer template</description>
```

to:

```xml
    <description>Broker-agnostic hexagonal reactive batch consumer template (Kafka reference slice)</description>
```

- [ ] **Step 3: Run `SampleConsumerIntegrationTest` with Docker/Testcontainers**

```bash
./mvnw test -Dtest='SampleConsumerIntegrationTest,SampleConsumerIntegrationTest$*'
```

Expected: `3/3` tests PASS (`NonRetryableFailure`, `RetryableFailure`, `SuccessfulMessage`) using `org.testcontainers.kafka.KafkaContainer`.

- [ ] **Step 4: Commit**

```bash
git add src/test/java/com/template/batchconsumer/adapter/in/kafka/SampleConsumerIntegrationTest.java pom.xml
git commit -m "refactor(test): use Testcontainers KafkaContainer and align pom description"
```

Expected: Commit succeeds via `.githooks/commit-msg`.

---

### Task 5: Update Documentation (`AGENTS.md`, `README.md`) and Run Full Verification Gate

**Files:**
- Modify: `AGENTS.md`
- Modify: `README.md`

- [ ] **Step 1: Update `AGENTS.md`**

In `AGENTS.md`:
1. Add `.github/workflows/ci.yml` and `Dockerfile` rows to the `Repository Map` table.
2. Update Invariant #9 (`Ops endpoint security`) to reflect that `management.server.port` defaults to `8081` (`MANAGEMENT_SERVER_PORT`) with liveness/readiness probes enabled, while write actions on `/actuator/consumers` still require network isolation or auth before external exposure.

- [ ] **Step 2: Update `README.md`**

In `README.md`:
1. Document `MANAGEMENT_SERVER_PORT` (`8081`), `/actuator/health/liveness`, `/actuator/health/readiness`, and `/actuator/consumers` on port `8081`.
2. Add a short section showing `docker build -t template-batch-consumer:local .` and the GitHub Actions CI checks (`commit-lint`, `secret-scan`, `test`).

- [ ] **Step 3: Run full verification gate**

```bash
./mvnw test
```

Expected: Every test suite passes (`130/130` tests: `124` existing non-Docker + `3` new management/probe HTTP tests + `3` Testcontainers Kafka integration tests), 0 failures, 0 errors, 0 skipped.

- [ ] **Step 4: Commit**

```bash
git add AGENTS.md README.md
git commit -m "docs(ops): document CI workflow, Dockerfile, and management port"
```

Expected: Commit succeeds via `.githooks/commit-msg` and `git status` is clean.
