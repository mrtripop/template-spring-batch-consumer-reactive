package com.template.batchconsumer.application.port.out;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public interface CredentialProviderPort {
    Mono<CredentialLease> current(String secretName);

    Mono<CredentialLease> forceRefresh(String secretName);

    Flux<CredentialRotationEvent> rotations(String secretName);
}
