package com.template.batchconsumer.config;

import com.template.batchconsumer.adapter.out.kafka.KafkaCredentialRotationCoordinator;
import com.template.batchconsumer.adapter.out.secret.LocalHttpCredentialAdapter;
import com.template.batchconsumer.adapter.out.secret.MountedFileCredentialAdapter;
import com.template.batchconsumer.adapter.out.secret.NoOpCredentialAdapter;
import com.template.batchconsumer.application.port.out.ConsumerLifecycleControlPort;
import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import com.template.batchconsumer.application.port.out.SecretValue;
import com.template.batchconsumer.application.service.CredentialAuthRetryOperator;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.common.config.SaslConfigs;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.web.reactive.function.client.WebClient;

import java.time.Clock;
import java.time.Duration;
import java.util.LinkedHashMap;
import java.util.Map;

@EnableConfigurationProperties(CredentialProperties.class)
@Configuration
public class CredentialConfig {
    public static final String KEY_SASL_JAAS_CONFIG = SaslConfigs.SASL_JAAS_CONFIG;
    public static final String KEY_SASL_MECHANISM = SaslConfigs.SASL_MECHANISM;

    @Bean
    public CredentialProviderPort credentialProviderPort(
            CredentialProperties properties,
            SampleConsumerProperties consumerProperties,
            MeterRegistry meterRegistry) {
        return switch (properties.mode()) {
            case NONE -> new NoOpCredentialAdapter();
            case FILE -> new MountedFileCredentialAdapter(
                    properties.file().baseDir(),
                    Duration.ofMillis(properties.file().pollIntervalMs()),
                    properties.file().jitterFraction(),
                    Duration.ofMillis(properties.file().forceRefreshCooldownMs()),
                    consumerProperties.id(),
                    consumerProperties.broker(),
                    meterRegistry,
                    Clock.systemUTC());
            case HTTP -> new LocalHttpCredentialAdapter(
                    WebClient.builder().baseUrl(properties.http().baseUrl()).build(),
                    properties.http().pathTemplate(),
                    Duration.ofMillis(properties.http().defaultTtlMs()),
                    properties.http().refreshAtTtlFraction(),
                    properties.http().jitterFraction(),
                    Duration.ofMillis(properties.http().forceRefreshCooldownMs()),
                    Duration.ofMillis(properties.http().requestTimeoutMs()),
                    consumerProperties.id(),
                    consumerProperties.broker(),
                    meterRegistry,
                    Clock.systemUTC());
        };
    }

    @Bean
    public CredentialAuthRetryOperator credentialAuthRetryOperator(
            CredentialProviderPort credentialProviderPort) {
        return new CredentialAuthRetryOperator(credentialProviderPort);
    }

    @Bean(destroyMethod = "close")
    public KafkaCredentialRotationCoordinator kafkaCredentialRotationCoordinator(
            CredentialProperties properties,
            SampleConsumerProperties consumerProperties,
            CredentialProviderPort credentialProviderPort,
            ConsumerLifecycleControlPort lifecycleControlPort,
            ConsumerFactory<?, ?> sampleConsumerFactory,
            ProducerFactory<?, ?> kafkaProducerFactory,
            MeterRegistry meterRegistry) {
        KafkaCredentialRotationCoordinator coordinator = new KafkaCredentialRotationCoordinator(
                credentialProviderPort,
                lifecycleControlPort,
                consumerProperties.id(),
                consumerProperties.broker(),
                properties.brokerSecretName(),
                lease -> applyKafkaCredentials(lease, sampleConsumerFactory, kafkaProducerFactory),
                meterRegistry);
        if (properties.mode() != CredentialProperties.Mode.NONE && properties.brokerRecycleOnRotation()) {
            coordinator.start();
        }
        return coordinator;
    }

    static void applyKafkaCredentials(
            CredentialLease lease,
            ConsumerFactory<?, ?> consumerFactory,
            ProducerFactory<?, ?> producerFactory) {
        Map<String, Object> updates = new LinkedHashMap<>();
        lease.value(KEY_SASL_JAAS_CONFIG)
                .map(SecretValue::expose)
                .ifPresent(value -> updates.put(KEY_SASL_JAAS_CONFIG, value));
        lease.value(KEY_SASL_MECHANISM)
                .map(SecretValue::expose)
                .ifPresent(value -> updates.put(KEY_SASL_MECHANISM, value));
        if (updates.isEmpty()) {
            return;
        }
        if (consumerFactory instanceof DefaultKafkaConsumerFactory<?, ?> defaultConsumerFactory) {
            defaultConsumerFactory.updateConfigs(updates);
        }
        if (producerFactory instanceof DefaultKafkaProducerFactory<?, ?> defaultProducerFactory) {
            defaultProducerFactory.updateConfigs(updates);
            defaultProducerFactory.reset();
        }
    }
}
