package com.template.batchconsumer.config;

import com.template.batchconsumer.adapter.out.secret.LocalHttpCredentialAdapter;
import com.template.batchconsumer.adapter.out.secret.MountedFileCredentialAdapter;
import com.template.batchconsumer.adapter.out.secret.NoOpCredentialAdapter;
import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import com.template.batchconsumer.application.port.out.SecretValue;
import com.template.batchconsumer.fixture.CredentialFixture;
import com.template.batchconsumer.fixture.SampleFixture;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;

import java.nio.file.Path;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

@DisplayName("Credential configuration")
class CredentialConfigTest {
    private static final String JAAS_CONFIG_VALUE = "org.apache.kafka.common.security.scram.ScramLoginModule required;";
    private static final String SASL_MECHANISM_VALUE = "SCRAM-SHA-512";

    private final CredentialConfig config = new CredentialConfig();
    private final SampleConsumerProperties consumerProperties = new SampleConsumerProperties(
            SampleFixture.CONSUMER_ID,
            SampleFixture.BROKER,
            SampleFixture.SOURCE,
            1,
            20_000L,
            "earliest",
            new SampleConsumerProperties.Retry(3, 1_000L, 2.0, 10_000L));

    @TempDir
    Path tempDir;

    @Nested
    @DisplayName("provider mode selection")
    class ProviderModeSelection {
        @Test
        @DisplayName("wires NoOp, MountedFile, or LocalHttp adapter according to consumer.credentials.mode")
        void selectsAdapterByMode() throws Exception {
            // Arrange
            SimpleMeterRegistry registry = new SimpleMeterRegistry();
            CredentialProperties.FileConfig fileConfig = new CredentialProperties.FileConfig(tempDir, 0L, 0.1, 1_000L);
            CredentialProperties.HttpConfig httpConfig = new CredentialProperties.HttpConfig(
                    "http://127.0.0.1:8200", "/v1/secret/data/{name}", 300_000L, 0.8, 0.1, 1_000L, 5_000L);

            // Act
            CredentialProviderPort none = config.credentialProviderPort(
                    new CredentialProperties(CredentialProperties.Mode.NONE, CredentialFixture.SECRET_NAME_BROKER, true, fileConfig, httpConfig),
                    consumerProperties,
                    registry);
            CredentialProviderPort file = config.credentialProviderPort(
                    new CredentialProperties(CredentialProperties.Mode.FILE, CredentialFixture.SECRET_NAME_BROKER, true, fileConfig, httpConfig),
                    consumerProperties,
                    registry);
            CredentialProviderPort http = config.credentialProviderPort(
                    new CredentialProperties(CredentialProperties.Mode.HTTP, CredentialFixture.SECRET_NAME_BROKER, true, fileConfig, httpConfig),
                    consumerProperties,
                    registry);

            // Assert
            try {
                assertThat(none).isInstanceOf(NoOpCredentialAdapter.class);
                assertThat(file).isInstanceOf(MountedFileCredentialAdapter.class);
                assertThat(http).isInstanceOf(LocalHttpCredentialAdapter.class);
            } finally {
                ((AutoCloseable) file).close();
                ((AutoCloseable) http).close();
            }
        }
    }

    @Nested
    @DisplayName("Kafka factory credential updates")
    class KafkaFactoryCredentialUpdates {
        @Test
        @DisplayName("updates SASL properties on both DefaultKafkaConsumerFactory and DefaultKafkaProducerFactory")
        void updatesConsumerAndProducerFactoryConfigs() {
            // Arrange
            DefaultKafkaConsumerFactory<String, String> consumerFactory = new DefaultKafkaConsumerFactory<>(Map.of());
            DefaultKafkaProducerFactory<Object, Object> producerFactory = new DefaultKafkaProducerFactory<>(Map.of());
            CredentialLease lease = new CredentialLease(
                    CredentialFixture.SECRET_NAME_BROKER,
                    Map.of(
                            CredentialConfig.KEY_SASL_JAAS_CONFIG, new SecretValue(JAAS_CONFIG_VALUE),
                            CredentialConfig.KEY_SASL_MECHANISM, new SecretValue(SASL_MECHANISM_VALUE)),
                    CredentialFixture.VERSION_V1,
                    CredentialFixture.LOADED_AT,
                    CredentialFixture.EXPIRES_AT);

            // Act
            CredentialConfig.applyKafkaCredentials(lease, consumerFactory, producerFactory);

            // Assert
            assertThat(consumerFactory.getConfigurationProperties())
                    .containsEntry(CredentialConfig.KEY_SASL_JAAS_CONFIG, JAAS_CONFIG_VALUE)
                    .containsEntry(CredentialConfig.KEY_SASL_MECHANISM, SASL_MECHANISM_VALUE);
            assertThat(producerFactory.getConfigurationProperties())
                    .containsEntry(CredentialConfig.KEY_SASL_JAAS_CONFIG, JAAS_CONFIG_VALUE)
                    .containsEntry(CredentialConfig.KEY_SASL_MECHANISM, SASL_MECHANISM_VALUE);
        }
    }
}
