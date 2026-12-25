package com.template.batchconsumer.adapter.out.kafka;

import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.port.out.ConsumerLifecycleControlPort;
import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import com.template.batchconsumer.application.port.out.CredentialRotationEvent;
import com.template.batchconsumer.application.port.out.SecretValue;
import com.template.batchconsumer.fixture.CredentialFixture;
import com.template.batchconsumer.fixture.SampleFixture;
import io.micrometer.core.instrument.Meter;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.test.StepVerifier;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("Kafka credential rotation coordinator")
class KafkaCredentialRotationCoordinatorTest {
    private CredentialProviderPort providerPort;
    private ConsumerLifecycleControlPort lifecycleControlPort;
    private Consumer<CredentialLease> brokerConfigUpdater;
    private SimpleMeterRegistry meterRegistry;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        providerPort = Mockito.mock(CredentialProviderPort.class);
        lifecycleControlPort = Mockito.mock(ConsumerLifecycleControlPort.class);
        brokerConfigUpdater = Mockito.mock(Consumer.class);
        meterRegistry = new SimpleMeterRegistry();
    }

    @Nested
    @DisplayName("graceful container recycle")
    class GracefulContainerRecycle {
        @Test
        @DisplayName("stops consumer, applies rotated configs, starts consumer, and records low-cardinality metric")
        void recyclesContainerInOrderOnRotationEvent() throws InterruptedException {
            // Arrange
            Sinks.Many<CredentialRotationEvent> rotationSink = Sinks.many().multicast().onBackpressureBuffer();
            CredentialLease v2 = CredentialFixture.leaseV2(CredentialFixture.SECRET_NAME_BROKER);
            when(providerPort.rotations(CredentialFixture.SECRET_NAME_BROKER)).thenReturn(rotationSink.asFlux());
            when(providerPort.current(CredentialFixture.SECRET_NAME_BROKER)).thenReturn(Mono.just(v2));

            CountDownLatch startedLatch = new CountDownLatch(1);
            doAnswer(invocation -> {
                startedLatch.countDown();
                return null;
            }).when(lifecycleControlPort).start(SampleFixture.CONSUMER_ID);

            try (KafkaCredentialRotationCoordinator coordinator = new KafkaCredentialRotationCoordinator(
                    providerPort,
                    lifecycleControlPort,
                    SampleFixture.CONSUMER_ID,
                    SampleFixture.BROKER,
                    CredentialFixture.SECRET_NAME_BROKER,
                    brokerConfigUpdater,
                    meterRegistry)) {
                coordinator.start();

                // Act
                rotationSink.tryEmitNext(new CredentialRotationEvent(
                        CredentialFixture.SECRET_NAME_BROKER,
                        CredentialFixture.VERSION_V1,
                        CredentialFixture.VERSION_V2,
                        CredentialFixture.LOADED_AT));
                boolean completed = startedLatch.await(3, TimeUnit.SECONDS);

                // Assert
                assertThat(completed).isTrue();
                verify(providerPort, Mockito.atLeast(2)).current(CredentialFixture.SECRET_NAME_BROKER);
                InOrder order = inOrder(lifecycleControlPort, brokerConfigUpdater);
                order.verify(lifecycleControlPort).stop(SampleFixture.CONSUMER_ID);
                order.verify(brokerConfigUpdater).accept(v2);
                order.verify(lifecycleControlPort).start(SampleFixture.CONSUMER_ID);

                for (Meter meter : meterRegistry.getMeters()) {
                    assertThat(meter.getId().getTags().stream().map(Tag::getKey).toList())
                            .allMatch(MetricNames.ALLOWED_TAGS::contains);
                }
            }
        }

        @Test
        @DisplayName("restarts consumer and records failure metric when config update fails")
        void restartsConsumerAndRecordsFailureMetricOnUpdaterError() {
            // Arrange
            CredentialLease v2 = CredentialFixture.leaseV2(CredentialFixture.SECRET_NAME_BROKER);
            when(providerPort.current(CredentialFixture.SECRET_NAME_BROKER)).thenReturn(Mono.just(v2));
            doThrow(new IllegalStateException("bad config")).when(brokerConfigUpdater).accept(v2);

            try (KafkaCredentialRotationCoordinator coordinator = new KafkaCredentialRotationCoordinator(
                    providerPort,
                    lifecycleControlPort,
                    SampleFixture.CONSUMER_ID,
                    SampleFixture.BROKER,
                    CredentialFixture.SECRET_NAME_BROKER,
                    brokerConfigUpdater,
                    meterRegistry)) {
                // Act
                StepVerifier.create(coordinator.recycleOnce()).verifyComplete();

                // Assert
                verify(lifecycleControlPort).stop(SampleFixture.CONSUMER_ID);
                verify(lifecycleControlPort).start(SampleFixture.CONSUMER_ID);
                double failureCount = meterRegistry.counter(
                        MetricNames.CREDENTIALS_ROTATED,
                        MetricNames.TAG_CONSUMER, SampleFixture.CONSUMER_ID,
                        MetricNames.TAG_BROKER, SampleFixture.BROKER,
                        MetricNames.TAG_OUTCOME, MetricNames.OUTCOME_FAILURE).count();
                assertThat(failureCount).isEqualTo(1.0);
            }
        }
    }

    @Nested
    @DisplayName("OAUTHBEARER token supplier")
    class TokenSupplierBehavior {
        @Test
        @DisplayName("returns the current token from CredentialProviderPort")
        void fetchesTokenFromPort() {
            // Arrange
            CredentialLease lease = new CredentialLease(
                    CredentialFixture.SECRET_NAME_BROKER,
                    Map.of(CredentialFixture.KEY_TOKEN, new SecretValue(CredentialFixture.VALUE_TOKEN_V1)),
                    CredentialFixture.VERSION_V1,
                    CredentialFixture.LOADED_AT,
                    CredentialFixture.EXPIRES_AT);
            when(providerPort.current(CredentialFixture.SECRET_NAME_BROKER)).thenReturn(Mono.just(lease));
            CredentialTokenSupplier supplier = new CredentialTokenSupplier(
                    providerPort,
                    CredentialFixture.SECRET_NAME_BROKER,
                    CredentialFixture.KEY_TOKEN,
                    Duration.ofSeconds(1));

            // Act
            SecretValue token = supplier.fetchToken();

            // Assert
            assertThat(token.expose()).isEqualTo(CredentialFixture.VALUE_TOKEN_V1);
        }
    }
}
