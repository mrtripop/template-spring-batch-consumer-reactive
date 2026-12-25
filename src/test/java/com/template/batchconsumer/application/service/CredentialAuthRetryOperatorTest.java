package com.template.batchconsumer.application.service;

import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import com.template.batchconsumer.fixture.CredentialFixture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

@DisplayName("Credential auth-retry operator")
class CredentialAuthRetryOperatorTest {
    private static final String AUTH_ERROR_MARKER = "28P01";
    private static final String RESULT_OK = "connected";

    private CredentialProviderPort providerPort;
    private CredentialAuthRetryOperator operator;

    @BeforeEach
    void setUp() {
        providerPort = Mockito.mock(CredentialProviderPort.class);
        operator = new CredentialAuthRetryOperator(providerPort);
    }

    @Nested
    @DisplayName("when current credentials succeed")
    class ProactiveSuccess {
        @Test
        @DisplayName("executes action once without forcing refresh")
        void executesOnceWithoutForceRefresh() {
            // Arrange
            CredentialLease v1 = CredentialFixture.leaseV1(CredentialFixture.SECRET_NAME_DATABASE);
            when(providerPort.current(CredentialFixture.SECRET_NAME_DATABASE)).thenReturn(Mono.just(v1));

            // Act
            Mono<String> result = operator.executeWithAuthRetry(
                    CredentialFixture.SECRET_NAME_DATABASE,
                    ex -> ex.getMessage() != null && ex.getMessage().contains(AUTH_ERROR_MARKER),
                    lease -> Mono.just(lease.version()));

            // Assert
            StepVerifier.create(result)
                    .expectNext(CredentialFixture.VERSION_V1)
                    .verifyComplete();
            verify(providerPort, never()).forceRefresh(CredentialFixture.SECRET_NAME_DATABASE);
        }
    }

    @Nested
    @DisplayName("when an auth failure occurs after rotation")
    class AuthFailureSelfHealing {
        @Test
        @DisplayName("forces refresh once and retries action with the rotated lease")
        void forcesRefreshAndRetriesOnce() {
            // Arrange
            CredentialLease v1 = CredentialFixture.leaseV1(CredentialFixture.SECRET_NAME_DATABASE);
            CredentialLease v2 = CredentialFixture.leaseV2(CredentialFixture.SECRET_NAME_DATABASE);
            when(providerPort.current(CredentialFixture.SECRET_NAME_DATABASE)).thenReturn(Mono.just(v1));
            when(providerPort.forceRefresh(CredentialFixture.SECRET_NAME_DATABASE)).thenReturn(Mono.just(v2));
            AtomicInteger attempts = new AtomicInteger();

            // Act
            Mono<String> result = operator.executeWithAuthRetry(
                    CredentialFixture.SECRET_NAME_DATABASE,
                    ex -> ex.getMessage() != null && ex.getMessage().contains(AUTH_ERROR_MARKER),
                    lease -> {
                        attempts.incrementAndGet();
                        if (lease.version().equals(CredentialFixture.VERSION_V1)) {
                            return Mono.error(new IllegalStateException(AUTH_ERROR_MARKER));
                        }
                        return Mono.just(RESULT_OK);
                    });

            // Assert
            StepVerifier.create(result)
                    .expectNext(RESULT_OK)
                    .verifyComplete();
            assertThat(attempts.get()).isEqualTo(2);
            verify(providerPort).forceRefresh(CredentialFixture.SECRET_NAME_DATABASE);
        }

        @Test
        @DisplayName("propagates error without retrying a second time when refreshed credentials still fail")
        void stopsAfterSingleAuthRetry() {
            // Arrange
            CredentialLease v1 = CredentialFixture.leaseV1(CredentialFixture.SECRET_NAME_DATABASE);
            CredentialLease v2 = CredentialFixture.leaseV2(CredentialFixture.SECRET_NAME_DATABASE);
            when(providerPort.current(CredentialFixture.SECRET_NAME_DATABASE)).thenReturn(Mono.just(v1));
            when(providerPort.forceRefresh(CredentialFixture.SECRET_NAME_DATABASE)).thenReturn(Mono.just(v2));
            AtomicInteger attempts = new AtomicInteger();

            // Act
            Mono<String> result = operator.executeWithAuthRetry(
                    CredentialFixture.SECRET_NAME_DATABASE,
                    ex -> ex.getMessage() != null && ex.getMessage().contains(AUTH_ERROR_MARKER),
                    lease -> {
                        attempts.incrementAndGet();
                        return Mono.error(new IllegalStateException(AUTH_ERROR_MARKER));
                    });

            // Assert
            StepVerifier.create(result)
                    .expectErrorMessage(AUTH_ERROR_MARKER)
                    .verify();
            assertThat(attempts.get()).isEqualTo(2);
        }
    }

    @Nested
    @DisplayName("when a non-auth failure occurs")
    class NonAuthFailure {
        @Test
        @DisplayName("propagates immediately without calling forceRefresh")
        void propagatesWithoutForceRefresh() {
            // Arrange
            CredentialLease v1 = CredentialFixture.leaseV1(CredentialFixture.SECRET_NAME_DATABASE);
            when(providerPort.current(CredentialFixture.SECRET_NAME_DATABASE)).thenReturn(Mono.just(v1));
            String nonAuthError = "connection timeout";

            // Act
            Mono<String> result = operator.executeWithAuthRetry(
                    CredentialFixture.SECRET_NAME_DATABASE,
                    ex -> ex.getMessage() != null && ex.getMessage().contains(AUTH_ERROR_MARKER),
                    lease -> Mono.error(new IllegalStateException(nonAuthError)));

            // Assert
            StepVerifier.create(result)
                    .expectErrorMessage(nonAuthError)
                    .verify();
            verify(providerPort, never()).forceRefresh(CredentialFixture.SECRET_NAME_DATABASE);
        }
    }
}
