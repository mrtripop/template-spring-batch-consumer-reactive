package com.template.batchconsumer.adapter.out.kafka;

import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import com.template.batchconsumer.application.port.out.SecretValue;

import java.time.Duration;
import java.util.Objects;

/**
 * Bridge for Kafka OAUTHBEARER AuthenticateCallbackHandler implementations running on Kafka's
 * background login thread to fetch the latest token without stopping the listener container.
 */
public final class CredentialTokenSupplier {
    private final CredentialProviderPort credentialProviderPort;
    private final String secretName;
    private final String tokenKey;
    private final Duration fetchTimeout;

    public CredentialTokenSupplier(
            CredentialProviderPort credentialProviderPort,
            String secretName,
            String tokenKey,
            Duration fetchTimeout) {
        this.credentialProviderPort = Objects.requireNonNull(
                credentialProviderPort, "credentialProviderPort must not be null");
        this.secretName = Objects.requireNonNull(secretName, "secretName must not be null");
        this.tokenKey = Objects.requireNonNull(tokenKey, "tokenKey must not be null");
        this.fetchTimeout = Objects.requireNonNull(fetchTimeout, "fetchTimeout must not be null");
    }

    public SecretValue fetchToken() {
        return credentialProviderPort.current(secretName)
                .map(lease -> lease.value(tokenKey)
                        .orElseThrow(() -> new IllegalStateException(
                                "Token key not present in credential lease: " + tokenKey)))
                .block(fetchTimeout);
    }
}
