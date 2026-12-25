package com.template.batchconsumer.adapter.out.kafka;

import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.port.out.ConsumerLifecycleControlPort;
import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import io.micrometer.core.instrument.MeterRegistry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.util.Objects;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;

public final class KafkaCredentialRotationCoordinator implements AutoCloseable {
    private static final Logger log = LoggerFactory.getLogger(KafkaCredentialRotationCoordinator.class);

    private final CredentialProviderPort credentialProviderPort;
    private final ConsumerLifecycleControlPort lifecycleControlPort;
    private final String consumerId;
    private final String broker;
    private final String brokerSecretName;
    private final Consumer<CredentialLease> brokerConfigUpdater;
    private final MeterRegistry meterRegistry;
    private final AtomicReference<Disposable> subscription = new AtomicReference<>();

    public KafkaCredentialRotationCoordinator(
            CredentialProviderPort credentialProviderPort,
            ConsumerLifecycleControlPort lifecycleControlPort,
            String consumerId,
            String broker,
            String brokerSecretName,
            Consumer<CredentialLease> brokerConfigUpdater,
            MeterRegistry meterRegistry) {
        this.credentialProviderPort = Objects.requireNonNull(
                credentialProviderPort, "credentialProviderPort must not be null");
        this.lifecycleControlPort = Objects.requireNonNull(
                lifecycleControlPort, "lifecycleControlPort must not be null");
        this.consumerId = Objects.requireNonNull(consumerId, "consumerId must not be null");
        this.broker = Objects.requireNonNull(broker, "broker must not be null");
        this.brokerSecretName = Objects.requireNonNull(brokerSecretName, "brokerSecretName must not be null");
        this.brokerConfigUpdater = Objects.requireNonNull(
                brokerConfigUpdater, "brokerConfigUpdater must not be null");
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
    }

    public void start() {
        // Prime the initial lease so file polling and HTTP TTL scheduling begin tracking the broker secret.
        credentialProviderPort.current(brokerSecretName)
                .subscribe(
                        ignored -> { },
                        error -> log.warn("Initial broker credential prime failed for consumerId={}: {}",
                                consumerId, error.getClass().getSimpleName()));
        Disposable next = credentialProviderPort.rotations(brokerSecretName)
                // Serialize recycles so overlapping secret swaps never race on container stop/start.
                .concatMap(event -> recycleOnce())
                .subscribe();
        Disposable previous = subscription.getAndSet(next);
        if (previous != null) {
            previous.dispose();
        }
    }

    public Mono<Void> recycleOnce() {
        return credentialProviderPort.current(brokerSecretName)
                .flatMap(lease -> Mono.fromRunnable(() -> applyGracefulRecycle(lease))
                        .subscribeOn(Schedulers.boundedElastic()))
                .doOnSuccess(ignored -> recordRotationMetric(MetricNames.OUTCOME_SUCCESS))
                .onErrorResume(error -> {
                    recordRotationMetric(MetricNames.OUTCOME_FAILURE);
                    log.warn("Graceful Kafka credential recycle failed for consumerId={}: {}",
                            consumerId, error.getClass().getSimpleName());
                    return Mono.empty();
                })
                .then();
    }

    private void applyGracefulRecycle(CredentialLease lease) {
        lifecycleControlPort.stop(consumerId);
        try {
            brokerConfigUpdater.accept(lease);
        } finally {
            lifecycleControlPort.start(consumerId);
        }
    }

    private void recordRotationMetric(String outcome) {
        meterRegistry.counter(
                MetricNames.CREDENTIALS_ROTATED,
                MetricNames.TAG_CONSUMER, consumerId,
                MetricNames.TAG_BROKER, broker,
                MetricNames.TAG_OUTCOME, outcome)
                .increment();
    }

    @Override
    public void close() {
        Disposable active = subscription.getAndSet(null);
        if (active != null) {
            active.dispose();
        }
    }
}
