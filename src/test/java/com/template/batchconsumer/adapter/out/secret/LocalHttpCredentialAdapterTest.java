package com.template.batchconsumer.adapter.out.secret;

import com.sun.net.httpserver.HttpServer;
import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialRotationEvent;
import com.template.batchconsumer.application.port.out.SecretValue;
import com.template.batchconsumer.fixture.CredentialFixture;
import com.template.batchconsumer.fixture.SampleFixture;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Local HTTP credential adapter")
class LocalHttpCredentialAdapterTest {
    private static final String PATH_TEMPLATE = "/v1/secret/data/{name}";
    private static final double REFRESH_AT_TTL_FRACTION = 0.8;
    private static final double JITTER_FRACTION = 0.1;

    private HttpServer server;
    private AtomicReference<String> responseBody;
    private AtomicInteger responseStatus;
    private SimpleMeterRegistry meterRegistry;
    private LocalHttpCredentialAdapter adapter;

    @BeforeEach
    void setUp() throws IOException {
        responseBody = new AtomicReference<>(
                "{\"data\":{\"data\":{\"password\":\"" + CredentialFixture.VALUE_PASSWORD_V1 + "\"}}}");
        responseStatus = new AtomicInteger(200);
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/v1/secret/data/", exchange -> {
            int status = responseStatus.get();
            byte[] payload = responseBody.get().getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(status, payload.length);
            try (OutputStream out = exchange.getResponseBody()) {
                out.write(payload);
            }
        });
        server.start();

        meterRegistry = new SimpleMeterRegistry();
        WebClient webClient = WebClient.builder()
                .baseUrl("http://127.0.0.1:" + server.getAddress().getPort())
                .build();
        adapter = new LocalHttpCredentialAdapter(
                webClient,
                PATH_TEMPLATE,
                Duration.ofMinutes(5),
                REFRESH_AT_TTL_FRACTION,
                JITTER_FRACTION,
                Duration.ZERO,
                Duration.ofSeconds(2),
                SampleFixture.CONSUMER_ID,
                SampleFixture.BROKER,
                meterRegistry,
                Clock.systemUTC());
    }

    @AfterEach
    void tearDown() {
        adapter.close();
        server.stop(0);
    }

    @Nested
    @DisplayName("when refreshing from a local sidecar")
    class SidecarRefresh {
        @Test
        @DisplayName("fetches Vault-style nested JSON, emits rotation on change, and preserves last-known-good on 500")
        void fetchesRotatesAndPreservesLastKnownGoodOnError() {
            // Arrange
            List<CredentialRotationEvent> events = new ArrayList<>();
            adapter.rotations(CredentialFixture.SECRET_NAME_DATABASE).subscribe(events::add);

            // Act
            CredentialLease v1 = adapter.current(CredentialFixture.SECRET_NAME_DATABASE).block();
            responseBody.set("{\"data\":{\"data\":{\"password\":\"" + CredentialFixture.VALUE_PASSWORD_V2 + "\"}}}");
            CredentialLease v2 = adapter.forceRefresh(CredentialFixture.SECRET_NAME_DATABASE).block();
            responseStatus.set(500);
            CredentialLease afterOutage = adapter.forceRefresh(CredentialFixture.SECRET_NAME_DATABASE).block();

            // Assert
            assertThat(v1).isNotNull();
            assertThat(v1.value(CredentialFixture.KEY_PASSWORD))
                    .map(SecretValue::expose)
                    .contains(CredentialFixture.VALUE_PASSWORD_V1);
            assertThat(v2).isNotNull();
            assertThat(v2.value(CredentialFixture.KEY_PASSWORD))
                    .map(SecretValue::expose)
                    .contains(CredentialFixture.VALUE_PASSWORD_V2);
            assertThat(afterOutage).isNotNull();
            assertThat(afterOutage.version()).isEqualTo(v2.version());
            assertThat(events).hasSize(1);
            assertThat(events.get(0).currentVersion()).isEqualTo(v2.version());

            for (Meter meter : meterRegistry.getMeters()) {
                assertThat(meter.getId().getTags().stream().map(Tag::getKey).toList())
                        .allMatch(MetricNames.ALLOWED_TAGS::contains);
            }
        }
    }

    @Nested
    @DisplayName("jitter calculation")
    class JitterBounds {
        @Test
        @DisplayName("computes pre-refresh delay within configured TTL fraction plus or minus jitter")
        void computesPreRefreshDelayWithinBounds() {
            // Arrange
            long ttlMs = 100_000L;

            // Act & Assert
            for (int i = 0; i < 50; i++) {
                long delayMs = LocalHttpCredentialAdapter.computePreRefreshDelayMs(
                        ttlMs, REFRESH_AT_TTL_FRACTION, JITTER_FRACTION);
                assertThat(delayMs).isBetween(72_000L, 88_000L);
            }
        }
    }

    @Nested
    @DisplayName("secret name validation")
    class SecretNameValidation {
        @Test
        @DisplayName("rejects path traversal and query injection characters in secret names")
        void rejectsUnsafeSecretNames() {
            // Arrange
            List<String> unsafeNames = List.of("../admin", "db?token=1", "db#frag", "a/b", " ");

            // Act & Assert
            for (String unsafeName : unsafeNames) {
                assertThatThrownBy(() -> adapter.current(unsafeName))
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Nested
    @DisplayName("BlockHound non-blocking compliance")
    class BlockHoundCompliance {
        @Test
        @DisplayName("current and forceRefresh execute cleanly from Schedulers.parallel without blocking errors")
        void executesSafelyFromParallelScheduler() {
            // Arrange & Act
            Mono<CredentialLease> pipeline = Mono.defer(() -> adapter.current(CredentialFixture.SECRET_NAME_DATABASE))
                    .flatMap(ignored -> adapter.forceRefresh(CredentialFixture.SECRET_NAME_DATABASE))
                    .subscribeOn(Schedulers.parallel());

            // Assert
            StepVerifier.create(pipeline)
                    .assertNext(lease -> assertThat(lease.value(CredentialFixture.KEY_PASSWORD))
                            .map(SecretValue::expose)
                            .contains(CredentialFixture.VALUE_PASSWORD_V1))
                    .verifyComplete();
        }
    }
}
