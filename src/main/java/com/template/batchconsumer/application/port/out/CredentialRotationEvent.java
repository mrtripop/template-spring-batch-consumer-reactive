package com.template.batchconsumer.application.port.out;

import java.time.Instant;
import java.util.Objects;

public record CredentialRotationEvent(
        String secretName,
        String previousVersion,
        String currentVersion,
        Instant rotatedAt) {

    public CredentialRotationEvent {
        if (secretName == null || secretName.isBlank()) {
            throw new IllegalArgumentException("secretName must not be blank");
        }
        if (currentVersion == null || currentVersion.isBlank()) {
            throw new IllegalArgumentException("currentVersion must not be blank");
        }
        Objects.requireNonNull(rotatedAt, "rotatedAt must not be null");
    }
}
