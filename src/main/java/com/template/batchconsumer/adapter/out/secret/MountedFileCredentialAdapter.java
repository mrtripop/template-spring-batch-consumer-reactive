package com.template.batchconsumer.adapter.out.secret;

import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import com.template.batchconsumer.application.port.out.CredentialRotationEvent;
import com.template.batchconsumer.application.port.out.SecretValue;
import io.micrometer.core.instrument.MeterRegistry;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

public final class MountedFileCredentialAdapter implements CredentialProviderPort, AutoCloseable {
    public static final String OUTCOME_SUCCESS = "SUCCESS";
    public static final String OUTCOME_FAILURE = "FAILURE";
    private static final String JSON_EXTENSION = ".json";

    private final Path baseDir;
    private final Duration pollInterval;
    private final double jitterFraction;
    private final Duration forceRefreshCooldown;
    private final String consumerId;
    private final String broker;
    private final MeterRegistry meterRegistry;
    private final Clock clock;

    private final Map<String, AtomicReference<CredentialLease>> cache = new ConcurrentHashMap<>();
    private final Map<String, Mono<CredentialLease>> inFlightRefreshes = new ConcurrentHashMap<>();
    private final Map<String, Instant> lastRefreshAttempt = new ConcurrentHashMap<>();
    private final Sinks.Many<CredentialRotationEvent> rotationSink =
            Sinks.many().multicast().directBestEffort();
    private final ScheduledExecutorService poller;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public MountedFileCredentialAdapter(
            Path baseDir,
            Duration pollInterval,
            double jitterFraction,
            Duration forceRefreshCooldown,
            String consumerId,
            String broker,
            MeterRegistry meterRegistry,
            Clock clock) {
        this.baseDir = Objects.requireNonNull(baseDir, "baseDir must not be null");
        this.pollInterval = Objects.requireNonNull(pollInterval, "pollInterval must not be null");
        if (jitterFraction < 0.0 || jitterFraction >= 1.0) {
            throw new IllegalArgumentException("jitterFraction must be in [0.0, 1.0)");
        }
        this.jitterFraction = jitterFraction;
        this.forceRefreshCooldown = Objects.requireNonNull(
                forceRefreshCooldown, "forceRefreshCooldown must not be null");
        this.consumerId = Objects.requireNonNull(consumerId, "consumerId must not be null");
        this.broker = Objects.requireNonNull(broker, "broker must not be null");
        this.meterRegistry = Objects.requireNonNull(meterRegistry, "meterRegistry must not be null");
        this.clock = Objects.requireNonNull(clock, "clock must not be null");
        this.poller = Executors.newSingleThreadScheduledExecutor(runnable -> {
            Thread thread = new Thread(runnable, "credential-file-poller");
            thread.setDaemon(true);
            return thread;
        });
        if (!pollInterval.isZero() && !pollInterval.isNegative()) {
            scheduleNextPoll();
        }
    }

    @Override
    public Mono<CredentialLease> current(String secretName) {
        validateSecretName(secretName);
        return Mono.defer(() -> {
            AtomicReference<CredentialLease> ref = cache.get(secretName);
            CredentialLease existing = ref == null ? null : ref.get();
            if (existing != null) {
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

    public void pollNow() {
        Set<String> trackedSecrets = Set.copyOf(cache.keySet());
        for (String secretName : trackedSecrets) {
            try {
                loadAndApply(secretName);
            } catch (RuntimeException ignored) {
                // Last-known-good lease stays intact; failure metric already recorded inside loadAndApply.
            }
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            poller.shutdownNow();
            rotationSink.tryEmitComplete();
        }
    }

    private Mono<CredentialLease> refreshSingleFlight(String secretName, boolean recordCooldown) {
        return inFlightRefreshes.computeIfAbsent(secretName, name -> {
            if (recordCooldown) {
                lastRefreshAttempt.put(name, clock.instant());
            }
            // Offload blocking filesystem I/O away from Reactor non-blocking threads (BlockHound invariant).
            return Mono.fromCallable(() -> loadAndApply(name))
                    .subscribeOn(Schedulers.boundedElastic())
                    .doFinally(signal -> inFlightRefreshes.remove(name))
                    .cache();
        });
    }

    private CredentialLease loadAndApply(String secretName) {
        try {
            CredentialLease loaded = readLeaseFromDisk(secretName);
            AtomicReference<CredentialLease> slot = cache.computeIfAbsent(secretName, ignored -> new AtomicReference<>());
            CredentialLease previous = slot.getAndSet(loaded);
            recordRefreshMetric(OUTCOME_SUCCESS);
            if (previous != null && !previous.version().equals(loaded.version())) {
                rotationSink.tryEmitNext(new CredentialRotationEvent(
                        secretName, previous.version(), loaded.version(), loaded.loadedAt()));
            }
            return loaded;
        } catch (RuntimeException | IOException ex) {
            recordRefreshMetric(OUTCOME_FAILURE);
            AtomicReference<CredentialLease> slot = cache.get(secretName);
            CredentialLease lastKnownGood = slot == null ? null : slot.get();
            if (lastKnownGood != null) {
                return lastKnownGood;
            }
            if (ex instanceof RuntimeException runtimeEx) {
                throw runtimeEx;
            }
            throw new IllegalStateException("Failed to load credential secret " + secretName, ex);
        }
    }

    private CredentialLease readLeaseFromDisk(String secretName) throws IOException {
        Path secretDir = baseDir.resolve(secretName);
        Path secretJson = baseDir.resolve(secretName + JSON_EXTENSION);
        Instant now = clock.instant();

        if (Files.isDirectory(secretDir)) {
            Map<String, SecretValue> values = new LinkedHashMap<>();
            try (Stream<Path> entries = Files.list(secretDir)) {
                for (Path entry : entries.toList()) {
                    String fileName = entry.getFileName().toString();
                    if (fileName.startsWith(".") || !Files.isRegularFile(entry)) {
                        continue;
                    }
                    String content = Files.readString(entry, StandardCharsets.UTF_8).stripTrailing();
                    values.put(fileName, new SecretValue(content));
                }
            }
            if (values.isEmpty()) {
                throw new IllegalStateException("Mounted secret directory is empty: " + secretName);
            }
            String version = CredentialCodec.computeVersion(values);
            return new CredentialLease(secretName, values, version, now, null);
        }

        if (Files.isRegularFile(secretJson)) {
            String rawJson = Files.readString(secretJson, StandardCharsets.UTF_8);
            CredentialCodec.ParsedPayload parsed = CredentialCodec.parseJson(rawJson);
            if (parsed.values().isEmpty()) {
                throw new IllegalStateException("Mounted secret JSON has no entries: " + secretName);
            }
            String version = CredentialCodec.computeVersion(parsed.values());
            Instant expiresAt = parsed.ttl().map(now::plus).orElse(null);
            return new CredentialLease(secretName, parsed.values(), version, now, expiresAt);
        }

        throw new IOException("Secret path not found for " + secretName);
    }

    private void scheduleNextPoll() {
        if (closed.get()) {
            return;
        }
        long delayMs = computeJitteredDelayMs(pollInterval.toMillis(), jitterFraction);
        poller.schedule(() -> {
            if (closed.get()) {
                return;
            }
            try {
                pollNow();
            } finally {
                scheduleNextPoll();
            }
        }, delayMs, TimeUnit.MILLISECONDS);
    }

    static long computeJitteredDelayMs(long baseDelayMs, double jitterFraction) {
        if (jitterFraction <= 0.0 || baseDelayMs <= 1L) {
            return Math.max(1L, baseDelayMs);
        }
        double factor = 1.0 + ThreadLocalRandom.current().nextDouble(-jitterFraction, jitterFraction);
        return Math.max(1L, Math.round(baseDelayMs * factor));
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
        if (secretName == null || secretName.isBlank()
                || secretName.contains("..") || secretName.contains("/") || secretName.contains("\\")) {
            throw new IllegalArgumentException("Invalid secretName: " + secretName);
        }
    }
}
