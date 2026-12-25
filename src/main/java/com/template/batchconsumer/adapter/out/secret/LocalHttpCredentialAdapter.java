package com.template.batchconsumer.adapter.out.secret;

import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import com.template.batchconsumer.application.port.out.CredentialRotationEvent;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.web.reactive.function.client.WebClient;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

public final class LocalHttpCredentialAdapter implements CredentialProviderPort, AutoCloseable {

    private final WebClient webClient;
    private final String pathTemplate;
    private final Duration defaultTtl;
    private final double refreshAtTtlFraction;
    private final double jitterFraction;
    private final Duration forceRefreshCooldown;
    private final Duration requestTimeout;
    private final String consumerId;
    private final String broker;
    private final MeterRegistry meterRegistry;
    private final Clock clock;

    private final Map<String, AtomicReference<CredentialLease>> cache = new ConcurrentHashMap<>();
    private final Map<String, Mono<CredentialLease>> inFlightRefreshes = new ConcurrentHashMap<>();
    private final Map<String, Instant> lastRefreshAttempt = new ConcurrentHashMap<>();
    private final Map<String, Disposable> scheduledRefreshes = new ConcurrentHashMap<>();
    private final Sinks.Many<CredentialRotationEvent> rotationSink =
            Sinks.many().multicast().directBestEffort();
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public LocalHttpCredentialAdapter(
            WebClient webClient,
            String pathTemplate,
            Duration defaultTtl,
            double refreshAtTtlFraction,
            double jitterFraction,
            Duration forceRefreshCooldown,
            Duration requestTimeout,
            String consumerId,
            String broker,
            MeterRegistry meterRegistry,
            Clock clock) {
        this.webClient = Objects.requireNonNull(webClient, "webClient must not be null");
        if (pathTemplate == null || pathTemplate.isBlank()) {
            throw new IllegalArgumentException("pathTemplate must not be blank");
        }
        this.pathTemplate = pathTemplate;
        this.defaultTtl = Objects.requireNonNull(defaultTtl, "defaultTtl must not be null");
        if (refreshAtTtlFraction <= SecretAdapterConstants.MIN_FRACTION
                || refreshAtTtlFraction > SecretAdapterConstants.MAX_FRACTION) {
            throw new IllegalArgumentException("refreshAtTtlFraction must be in (0.0, 1.0]");
        }
        if (jitterFraction < SecretAdapterConstants.MIN_FRACTION
                || jitterFraction >= SecretAdapterConstants.MAX_FRACTION) {
            throw new IllegalArgumentException("jitterFraction must be in [0.0, 1.0)");
        }
        this.refreshAtTtlFraction = refreshAtTtlFraction;
        this.jitterFraction = jitterFraction;
        this.forceRefreshCooldown = Objects.requireNonNull(
                forceRefreshCooldown, "forceRefreshCooldown must not be null");
        this.requestTimeout = Objects.requireNonNull(requestTimeout, "requestTimeout must not be null");
        this.consumerId = Objects.requireNonNull(consumerId, "consumerId must not be null");
        this.broker = Objects.requireNonNull(broker, "broker must not be null");
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
    }

    @Override
    public Mono<CredentialLease> current(String secretName) {
        validateSecretName(secretName);
        return Mono.defer(() -> {
            AtomicReference<CredentialLease> ref = cache.get(secretName);
            CredentialLease existing = ref == null ? null : ref.get();
            if (existing != null && !existing.isExpiredAt(clock.instant())) {
                return Mono.just(existing);
            }
            return refreshSingleFlight(secretName, false);
        });
    }

    @Override
    public Mono<CredentialLease> forceRefresh(String secretName) {
        validateSecretName(secretName);
        return Mono.defer(() -> {
            Instant now = clock.instant();
            Instant lastAttempt = lastRefreshAttempt.get(secretName);
            AtomicReference<CredentialLease> ref = cache.get(secretName);
            CredentialLease existing = ref == null ? null : ref.get();
            if (existing != null
                    && lastAttempt != null
                    && Duration.between(lastAttempt, now).compareTo(forceRefreshCooldown) < 0) {
                return Mono.just(existing);
            }
            return refreshSingleFlight(secretName, true);
        });
    }

    @Override
    public Flux<CredentialRotationEvent> rotations(String secretName) {
        validateSecretName(secretName);
        return rotationSink.asFlux()
                .filter(event -> event.secretName().equals(secretName));
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            scheduledRefreshes.values().forEach(Disposable::dispose);
            scheduledRefreshes.clear();
            rotationSink.tryEmitComplete();
        }
    }

    private Mono<CredentialLease> refreshSingleFlight(String secretName, boolean recordCooldown) {
        return inFlightRefreshes.computeIfAbsent(secretName, name -> {
            if (recordCooldown) {
                lastRefreshAttempt.put(name, clock.instant());
            }
            String resolvedPath = pathTemplate.replace(SecretAdapterConstants.NAME_PLACEHOLDER, name);
            return webClient.get()
                    .uri(resolvedPath)
                    .retrieve()
                    .bodyToMono(String.class)
                    .timeout(requestTimeout)
                    .map(rawJson -> applyLoadedJson(name, rawJson))
                    .onErrorResume(error -> handleRefreshFailure(name, error))
                    .doFinally(signal -> inFlightRefreshes.remove(name))
                    .cache();
        });
    }

    private CredentialLease applyLoadedJson(String secretName, String rawJson) {
        CredentialCodec.ParsedPayload parsed = CredentialCodec.parseJson(rawJson);
        if (parsed.values().isEmpty()) {
            throw new IllegalStateException("HTTP secret response contained no entries for " + secretName);
        }
        Instant now = clock.instant();
        Duration effectiveTtl = parsed.ttl().orElse(defaultTtl);
        Instant expiresAt = effectiveTtl.isZero() || effectiveTtl.isNegative() ? null : now.plus(effectiveTtl);
        String version = CredentialCodec.computeVersion(parsed.values());
        CredentialLease loaded = new CredentialLease(secretName, parsed.values(), version, now, expiresAt);

        AtomicReference<CredentialLease> slot = cache.computeIfAbsent(secretName, ignored -> new AtomicReference<>());
        CredentialLease previous = slot.getAndSet(loaded);
        recordRefreshMetric(MetricNames.OUTCOME_SUCCESS);
        if (previous != null && !previous.version().equals(loaded.version())) {
            rotationSink.tryEmitNext(new CredentialRotationEvent(
                    secretName, previous.version(), loaded.version(), loaded.loadedAt()));
        }
        scheduleProactiveRefresh(secretName, effectiveTtl);
        return loaded;
    }

    private Mono<CredentialLease> handleRefreshFailure(String secretName, Throwable error) {
        recordRefreshMetric(MetricNames.OUTCOME_FAILURE);
        AtomicReference<CredentialLease> slot = cache.get(secretName);
        CredentialLease lastKnownGood = slot == null ? null : slot.get();
        if (lastKnownGood != null) {
            scheduleProactiveRefresh(secretName, defaultTtl);
            return Mono.just(lastKnownGood);
        }
        return Mono.error(error);
    }

    private void scheduleProactiveRefresh(String secretName, Duration ttl) {
        if (closed.get() || ttl.isZero() || ttl.isNegative()) {
            return;
        }
        long delayMs = computePreRefreshDelayMs(ttl.toMillis(), refreshAtTtlFraction, jitterFraction);
        Disposable next = Mono.delay(Duration.ofMillis(delayMs), Schedulers.parallel())
                .flatMap(ignored -> closed.get() ? Mono.empty() : refreshSingleFlight(secretName, false))
                .subscribe(ignored -> { }, ignored -> { });
        Disposable previous = scheduledRefreshes.put(secretName, next);
        if (previous != null) {
            previous.dispose();
        }
    }

    static long computePreRefreshDelayMs(long ttlMs, double refreshAtTtlFraction, double jitterFraction) {
        double baseDelay = ttlMs * refreshAtTtlFraction;
        if (jitterFraction <= SecretAdapterConstants.MIN_FRACTION
                || baseDelay <= SecretAdapterConstants.MIN_DELAY_MS) {
            return Math.max(SecretAdapterConstants.MIN_DELAY_MS, Math.round(baseDelay));
        }
        // Jitter spreads proactive sidecar renewals across pod fleets without needing a circuit breaker.
        double factor = SecretAdapterConstants.BASE_JITTER_MULTIPLIER
                + ThreadLocalRandom.current().nextDouble(-jitterFraction, jitterFraction);
        return Math.max(SecretAdapterConstants.MIN_DELAY_MS, Math.round(baseDelay * factor));
    }

    private void recordRefreshMetric(String outcome) {
        meterRegistry.counter(
                MetricNames.CREDENTIALS_REFRESHED,
                MetricNames.TAG_CONSUMER, consumerId,
                MetricNames.TAG_BROKER, broker,
                MetricNames.TAG_OUTCOME, outcome)
                .increment();
    }

    private static void validateSecretName(String secretName) {
        if (secretName == null || secretName.isBlank()) {
            throw new IllegalArgumentException("secretName must not be blank");
        }
    }
}
