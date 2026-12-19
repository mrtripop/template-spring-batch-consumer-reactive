package com.template.batchconsumer.application.service;

import com.template.batchconsumer.application.logging.CanonicalLogFormatter;
import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.port.in.ConsumeMessageUseCase;
import com.template.batchconsumer.application.port.in.ConsumerLifecycleUseCase;
import com.template.batchconsumer.application.port.in.MessageProcessor;
import com.template.batchconsumer.application.port.out.ConsumerLifecycleControlPort;
import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import com.template.batchconsumer.domain.model.ConsumerStatus;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Mono;

import java.util.List;
import java.util.concurrent.TimeUnit;

public class ConsumerOrchestrationService<T> implements ConsumeMessageUseCase<T>, ConsumerLifecycleUseCase {

    private static final Logger log = LoggerFactory.getLogger(ConsumerOrchestrationService.class);

    private final String consumerId;
    private final String broker;
    private final MessageProcessor<T> messageProcessor;
    private final MeterRegistry meterRegistry;
    private final ConsumerLifecycleControlPort lifecycleControlPort;

    public ConsumerOrchestrationService(
            String consumerId,
            String broker,
            MessageProcessor<T> messageProcessor,
            MeterRegistry meterRegistry,
            ConsumerLifecycleControlPort lifecycleControlPort) {
        this.consumerId = consumerId;
        this.broker = broker;
        this.messageProcessor = messageProcessor;
        this.meterRegistry = meterRegistry;
        this.lifecycleControlPort = lifecycleControlPort;
    }

    @Override
    public Mono<ProcessingOutcome> consume(MessageEnvelope<T> envelope) {
        Timer.Sample sample = Timer.start(meterRegistry);
        return messageProcessor.process(envelope)
                .doOnNext(outcome -> recordOutcome(envelope, outcome, null, sample))
                .doOnError(error -> {
                    ProcessingOutcome outcome = error instanceof NonRetryableProcessingException
                            ? ProcessingOutcome.NON_RETRYABLE_FAILURE
                            : ProcessingOutcome.RETRYABLE_FAILURE;
                    recordOutcome(envelope, outcome, error, sample);
                });
    }

    // Counts delivery attempts, not unique messages — retries emit one metric increment and log line per attempt.
    private void recordOutcome(
            MessageEnvelope<T> envelope,
            ProcessingOutcome outcome,
            Throwable error,
            Timer.Sample sample) {
        meterRegistry.counter(
                MetricNames.MESSAGES_PROCESSED,
                MetricNames.TAG_CONSUMER, consumerId,
                MetricNames.TAG_BROKER, broker,
                MetricNames.TAG_OUTCOME, outcome.name())
                .increment();
        long durationNanos = sample.stop(meterRegistry.timer(
                MetricNames.PROCESSING_DURATION,
                MetricNames.TAG_CONSUMER, consumerId,
                MetricNames.TAG_BROKER, broker));
        long durationMs = TimeUnit.NANOSECONDS.toMillis(durationNanos);
        String line = CanonicalLogFormatter.format(broker, envelope, outcome, durationMs, error);
        switch (outcome) {
            case SUCCESS -> log.info("{}", line);
            case RETRYABLE_FAILURE -> log.warn("{}", line);
            case NON_RETRYABLE_FAILURE -> log.error("{}", line);
        }
    }

    @Override
    public void start(String targetConsumerId) {
        lifecycleControlPort.start(targetConsumerId);
    }

    @Override
    public void stop(String targetConsumerId) {
        lifecycleControlPort.stop(targetConsumerId);
    }

    @Override
    public void pause(String targetConsumerId) {
        lifecycleControlPort.pause(targetConsumerId);
    }

    @Override
    public void resume(String targetConsumerId) {
        lifecycleControlPort.resume(targetConsumerId);
    }

    @Override
    public ConsumerStatus status(String targetConsumerId) {
        return lifecycleControlPort.status(targetConsumerId);
    }

    @Override
    public List<ConsumerStatus> statuses() {
        return lifecycleControlPort.statuses();
    }
}
