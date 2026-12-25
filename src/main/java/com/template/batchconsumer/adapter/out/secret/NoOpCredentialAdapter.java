package com.template.batchconsumer.adapter.out.secret;

import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.CredentialProviderPort;
import com.template.batchconsumer.application.port.out.CredentialRotationEvent;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public final class NoOpCredentialAdapter implements CredentialProviderPort {
    @Override
    public Mono<CredentialLease> current(String secretName) {
        return Mono.error(new IllegalStateException(
                "Credential rotation is disabled (consumer.credentials.mode=none) for secret " + secretName));
    }

    @Override
    public Mono<CredentialLease> forceRefresh(String secretName) {
        return current(secretName);
    }

    @Override
    public Flux<CredentialRotationEvent> rotations(String secretName) {
        return Flux.never();
    }
}
