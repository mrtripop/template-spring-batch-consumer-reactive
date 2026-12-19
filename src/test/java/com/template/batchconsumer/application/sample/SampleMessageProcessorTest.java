package com.template.batchconsumer.application.sample;

import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import com.template.batchconsumer.domain.exception.RetryableProcessingException;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;
import com.template.batchconsumer.fixture.SampleFixture;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

@DisplayName("Sample message processor")
class SampleMessageProcessorTest {
    private final SampleMessageProcessor processor = new SampleMessageProcessor();

    @Nested
    @DisplayName("when given an ordinary payload")
    class OrdinaryPayload {
        @Test
        @DisplayName("succeeds without throwing an exception")
        void succeedsForOrdinaryPayload() {
            MessageEnvelope<SamplePayload> envelope = SampleFixture.envelope(
                    "key", SampleFixture.samplePayload("id-1", "hello world"));

            Mono<ProcessingOutcome> result = processor.process(envelope);

            StepVerifier.create(result)
                    .expectNext(ProcessingOutcome.SUCCESS)
                    .verifyComplete();
        }
    }

    @Nested
    @DisplayName("when given a failure trigger payload")
    class FailureTriggers {
        @Test
        @DisplayName("the retryable trigger raises a RetryableProcessingException")
        void raisesRetryableExceptionForRetryTrigger() {
            MessageEnvelope<SamplePayload> envelope = SampleFixture.envelope(
                    "key", SampleFixture.samplePayload("id-1", SampleMessageProcessor.RETRYABLE_TRIGGER));

            Mono<ProcessingOutcome> result = processor.process(envelope);

            StepVerifier.create(result)
                    .expectError(RetryableProcessingException.class)
                    .verify();
        }

        @Test
        @DisplayName("the non-retryable trigger raises a NonRetryableProcessingException")
        void raisesNonRetryableExceptionForFatalTrigger() {
            MessageEnvelope<SamplePayload> envelope = SampleFixture.envelope(
                    "key", SampleFixture.samplePayload("id-1", SampleMessageProcessor.NON_RETRYABLE_TRIGGER));

            Mono<ProcessingOutcome> result = processor.process(envelope);

            StepVerifier.create(result)
                    .expectError(NonRetryableProcessingException.class)
                    .verify();
        }
    }
}
