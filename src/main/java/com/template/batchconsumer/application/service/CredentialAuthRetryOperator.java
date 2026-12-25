package com.template.batchconsumer.application.service;

import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import reactor.core.publisher.Mono;

import java.util.Objects;
import java.util.function.Function;
import java.util.function.Predicate;

public final class CredentialAuthRetryOperator {
    private final CredentialProviderPort credentialProviderPort;

    public CredentialAuthRetryOperator(CredentialProviderPort credentialProviderPort) {
        this.credentialProviderPort = Objects.requireNonNull(
                credentialProviderPort, "credentialProviderPort must not be null");
    }

    /**
     * Executes an action with the current credential lease and retries once after a forced
     * refresh when the error matches an authentication failure (analogous to aws-secretsmanager-jdbc).
     */
    public <T> Mono<T> executeWithAuthRetry(
            String secretName,
            Predicate<Throwable> isAuthFailure,
            Function<CredentialLease, Mono<T>> action) {
        Objects.requireNonNull(isAuthFailure, "isAuthFailure must not be null");
        Objects.requireNonNull(action, "action must not be null");

        return credentialProviderPort.current(secretName)
                .flatMap(action)
                .onErrorResume(isAuthFailure, ignored ->
                        credentialProviderPort.forceRefresh(secretName).flatMap(action));
    }
}
