package com.template.batchconsumer.application.sample;

import com.template.batchconsumer.application.port.in.MessageProcessor;
import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import com.template.batchconsumer.domain.exception.RetryableProcessingException;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;
import reactor.core.publisher.Mono;

/**
 * Living example implementation of {@link MessageProcessor} and source for
 * {@code scripts/scaffold-consumer.sh}.
 */
public class SampleMessageProcessor implements MessageProcessor<SamplePayload> {

    public static final String RETRYABLE_TRIGGER = "FAIL_RETRYABLE";
    public static final String NON_RETRYABLE_TRIGGER = "FAIL_FATAL";

    @Override
    public Mono<ProcessingOutcome> process(MessageEnvelope<SamplePayload> envelope) {
        String message = envelope.payload().message();
        if (RETRYABLE_TRIGGER.equals(message)) {
            return Mono.error(new RetryableProcessingException(
                    "simulated transient failure for id=" + envelope.payload().id()));
        }
        if (NON_RETRYABLE_TRIGGER.equals(message)) {
            return Mono.error(new NonRetryableProcessingException(
                    "simulated fatal failure for id=" + envelope.payload().id()));
        }
        return Mono.just(ProcessingOutcome.SUCCESS);
    }
}
