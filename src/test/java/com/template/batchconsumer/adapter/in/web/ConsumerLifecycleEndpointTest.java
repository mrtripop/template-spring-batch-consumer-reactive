package com.template.batchconsumer.adapter.in.web;

import com.template.batchconsumer.application.port.in.ConsumerLifecycleUseCase;
import com.template.batchconsumer.domain.model.ConsumerStatus;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import org.springframework.boot.actuate.endpoint.web.WebEndpointResponse;

import java.time.Instant;
import java.util.List;
import java.util.NoSuchElementException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("Consumer lifecycle endpoint (Java-method level)")
class ConsumerLifecycleEndpointTest {
    private static final String CONSUMER_ID = "sample-consumer";
    private static final String UNKNOWN_CONSUMER_ID = "does-not-exist";

    private final ConsumerLifecycleUseCase useCase = Mockito.mock(ConsumerLifecycleUseCase.class);
    private final ConsumerLifecycleEndpoint endpoint = new ConsumerLifecycleEndpoint(useCase);

    @Nested
    @DisplayName("read operations")
    class ReadOperations {
        @Test
        @DisplayName("statuses() delegates to the use case")
        void statusesDelegatesToUseCase() {
            ConsumerStatus status = new ConsumerStatus(CONSUMER_ID, ConsumerStatus.State.RUNNING, Instant.now());
            when(useCase.statuses()).thenReturn(List.of(status));

            assertThat(endpoint.statuses()).containsExactly(status);
        }

        @Test
        @DisplayName("status(id) delegates to the use case for a known consumer")
        void statusDelegatesToUseCaseForGivenId() {
            ConsumerStatus status = new ConsumerStatus(CONSUMER_ID, ConsumerStatus.State.PAUSED, Instant.now());
            when(useCase.status(CONSUMER_ID)).thenReturn(status);

            WebEndpointResponse<ConsumerStatus> response = endpoint.status(CONSUMER_ID);

            assertThat(response.getStatus()).isEqualTo(WebEndpointResponse.STATUS_OK);
            assertThat(response.getBody()).isEqualTo(status);
        }

        @Test
        @DisplayName("status(id) returns 404 for an unknown consumer")
        void statusReturnsNotFoundForUnknownConsumerId() {
            when(useCase.status(UNKNOWN_CONSUMER_ID)).thenThrow(new NoSuchElementException("no such container"));

            WebEndpointResponse<ConsumerStatus> response = endpoint.status(UNKNOWN_CONSUMER_ID);

            assertThat(response.getStatus()).isEqualTo(WebEndpointResponse.STATUS_NOT_FOUND);
        }
    }

    @Nested
    @DisplayName("write operations")
    class WriteOperations {
        @Test
        @DisplayName("PAUSE calls pause() and returns 200")
        void applyActionPauseCallsPause() {
            WebEndpointResponse<Void> response = endpoint.applyAction(CONSUMER_ID, ConsumerLifecycleEndpoint.Action.PAUSE);

            verify(useCase).pause(CONSUMER_ID);
            assertThat(response.getStatus()).isEqualTo(WebEndpointResponse.STATUS_OK);
        }

        @Test
        @DisplayName("RESUME calls resume()")
        void applyActionResumeCallsResume() {
            endpoint.applyAction(CONSUMER_ID, ConsumerLifecycleEndpoint.Action.RESUME);

            verify(useCase).resume(CONSUMER_ID);
        }

        @Test
        @DisplayName("STOP calls stop()")
        void applyActionStopCallsStop() {
            endpoint.applyAction(CONSUMER_ID, ConsumerLifecycleEndpoint.Action.STOP);

            verify(useCase).stop(CONSUMER_ID);
        }

        @Test
        @DisplayName("START calls start()")
        void applyActionStartCallsStart() {
            endpoint.applyAction(CONSUMER_ID, ConsumerLifecycleEndpoint.Action.START);

            verify(useCase).start(CONSUMER_ID);
        }

        @Test
        @DisplayName("an action for an unknown consumer returns 404")
        void applyActionReturnsNotFoundForUnknownConsumerId() {
            doThrow(new NoSuchElementException("no such container")).when(useCase).pause(UNKNOWN_CONSUMER_ID);

            WebEndpointResponse<Void> response =
                    endpoint.applyAction(UNKNOWN_CONSUMER_ID, ConsumerLifecycleEndpoint.Action.PAUSE);

            assertThat(response.getStatus()).isEqualTo(WebEndpointResponse.STATUS_NOT_FOUND);
        }
    }
}
