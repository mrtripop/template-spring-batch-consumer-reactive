package com.template.batchconsumer.adapter.out.secret;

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
import org.junit.jupiter.api.io.TempDir;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Mounted file credential adapter")
class MountedFileCredentialAdapterTest {
    private static final double JITTER_FRACTION = 0.1;

    @TempDir
    Path tempDir;

    private SimpleMeterRegistry meterRegistry;
    private MountedFileCredentialAdapter adapter;

    @BeforeEach
    void setUp() {
        meterRegistry = new SimpleMeterRegistry();
        adapter = new MountedFileCredentialAdapter(
                tempDir,
                Duration.ZERO,
                JITTER_FRACTION,
                Duration.ZERO,
                SampleFixture.CONSUMER_ID,
                SampleFixture.BROKER,
                meterRegistry,
                Clock.systemUTC());
    }

    @AfterEach
    void tearDown() {
        adapter.close();
    }

    @Nested
    @DisplayName("when loading mounted directory secrets")
    class DirectorySecrets {
        @Test
        @DisplayName("loads files, ignores hidden Kubernetes metadata entries, and emits rotation only when checksum changes")
        void loadsDirectoryAndEmitsRotationOnChange() throws IOException {
            // Arrange
            Path secretDir = Files.createDirectory(tempDir.resolve(CredentialFixture.SECRET_NAME_BROKER));
            Files.writeString(secretDir.resolve(CredentialFixture.KEY_USERNAME), CredentialFixture.VALUE_USERNAME_V1 + "\n", StandardCharsets.UTF_8);
            Files.writeString(secretDir.resolve(CredentialFixture.KEY_PASSWORD), CredentialFixture.VALUE_PASSWORD_V1, StandardCharsets.UTF_8);
            Files.writeString(secretDir.resolve("..data"), "ignored", StandardCharsets.UTF_8);

            List<CredentialRotationEvent> events = new ArrayList<>();
            adapter.rotations(CredentialFixture.SECRET_NAME_BROKER).subscribe(events::add);

            // Act
            CredentialLease initial = adapter.current(CredentialFixture.SECRET_NAME_BROKER).block();
            adapter.pollNow();
            Files.writeString(secretDir.resolve(CredentialFixture.KEY_PASSWORD), CredentialFixture.VALUE_PASSWORD_V2, StandardCharsets.UTF_8);
            adapter.pollNow();
            CredentialLease rotated = adapter.current(CredentialFixture.SECRET_NAME_BROKER).block();

            // Assert
            assertThat(initial).isNotNull();
            assertThat(initial.values()).doesNotContainKey("..data");
            assertThat(initial.value(CredentialFixture.KEY_USERNAME))
                    .map(SecretValue::expose)
                    .contains(CredentialFixture.VALUE_USERNAME_V1);
            assertThat(initial.value(CredentialFixture.KEY_PASSWORD))
                    .map(SecretValue::expose)
                    .contains(CredentialFixture.VALUE_PASSWORD_V1);

            assertThat(rotated).isNotNull();
            assertThat(rotated.value(CredentialFixture.KEY_PASSWORD))
                    .map(SecretValue::expose)
                    .contains(CredentialFixture.VALUE_PASSWORD_V2);
            assertThat(events).hasSize(1);
            assertThat(events.get(0).previousVersion()).isEqualTo(initial.version());
            assertThat(events.get(0).currentVersion()).isEqualTo(rotated.version());

            for (Meter meter : meterRegistry.getMeters()) {
                assertThat(meter.getId().getTags().stream().map(Tag::getKey).toList())
                        .allMatch(MetricNames.ALLOWED_TAGS::contains);
            }
        }
    }

    @Nested
    @DisplayName("when loading JSON secrets and handling transient corruption")
    class JsonSecretsAndResilience {
        @Test
        @DisplayName("preserves last-known-good lease when rotated JSON file is temporarily corrupt")
        void preservesLastKnownGoodOnCorruptFile() throws IOException {
            // Arrange
            Path secretFile = tempDir.resolve(CredentialFixture.SECRET_NAME_DATABASE + ".json");
            String validJson = "{\"data\":{\"password\":\"" + CredentialFixture.VALUE_PASSWORD_V1 + "\"}}";
            Files.writeString(secretFile, validJson, StandardCharsets.UTF_8);

            // Act
            CredentialLease initial = adapter.current(CredentialFixture.SECRET_NAME_DATABASE).block();
            Files.writeString(secretFile, "{corrupt-json", StandardCharsets.UTF_8);
            adapter.pollNow();
            CredentialLease afterCorruption = adapter.current(CredentialFixture.SECRET_NAME_DATABASE).block();

            // Assert
            assertThat(initial).isNotNull();
            assertThat(afterCorruption).isNotNull();
            assertThat(afterCorruption.version()).isEqualTo(initial.version());
            assertThat(afterCorruption.value(CredentialFixture.KEY_PASSWORD))
                    .map(SecretValue::expose)
                    .contains(CredentialFixture.VALUE_PASSWORD_V1);
            double failures = meterRegistry.counter(
                    MetricNames.CREDENTIALS_REFRESHED,
                    MetricNames.TAG_CONSUMER, SampleFixture.CONSUMER_ID,
                    MetricNames.TAG_BROKER, SampleFixture.BROKER,
                    MetricNames.TAG_OUTCOME, MetricNames.OUTCOME_FAILURE).count();
            assertThat(failures).isEqualTo(1.0);
        }
    }

    @Nested
    @DisplayName("secret name validation")
    class SecretNameValidation {
        @Test
        @DisplayName("rejects path traversal and invalid path characters in secret names")
        void rejectsUnsafeSecretNames() {
            // Arrange
            List<String> unsafeNames = List.of("../etc", "dir/secret", "dir\\secret", "secret?x=1", "");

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
        void executesSafelyFromParallelScheduler() throws IOException {
            // Arrange
            Path secretFile = tempDir.resolve(CredentialFixture.SECRET_NAME_BROKER + ".json");
            String validJson = "{\"" + CredentialFixture.KEY_TOKEN + "\":\"" + CredentialFixture.VALUE_TOKEN_V1 + "\"}";
            Files.writeString(secretFile, validJson, StandardCharsets.UTF_8);

            // Act
            Mono<CredentialLease> pipeline = Mono.defer(() -> adapter.current(CredentialFixture.SECRET_NAME_BROKER))
                    .flatMap(ignored -> adapter.forceRefresh(CredentialFixture.SECRET_NAME_BROKER))
                    .subscribeOn(Schedulers.parallel());

            // Assert
            StepVerifier.create(pipeline)
                    .assertNext(lease -> assertThat(lease.value(CredentialFixture.KEY_TOKEN))
                            .map(SecretValue::expose)
                            .contains(CredentialFixture.VALUE_TOKEN_V1))
                    .verifyComplete();
        }
    }
}
