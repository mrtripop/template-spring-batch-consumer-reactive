package com.template.batchconsumer.application.port.out;

import java.time.Instant;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

public record CredentialLease(
        String secretName,
        Map<String, SecretValue> values,
        String version,
        Instant loadedAt,
        Instant expiresAt) {

    public CredentialLease {
        if (secretName == null || secretName.isBlank()) {
            throw new IllegalArgumentException("secretName must not be blank");
        }
        if (version == null || version.isBlank()) {
            throw new IllegalArgumentException("version must not be blank");
        }
        Objects.requireNonNull(loadedAt, "loadedAt must not be null");
        values = values == null ? Map.of() : Map.copyOf(values);
    }

    public Optional<SecretValue> value(String key) {
        return Optional.ofNullable(values.get(key));
    }

    public boolean isExpiredAt(Instant referenceTime) {
        return expiresAt != null && !expiresAt.isAfter(referenceTime);
    }

    @Override
    public String toString() {
        return "CredentialLease[secretName=" + secretName
                + ", keys=" + values.keySet()
                + ", version=" + version
                + ", loadedAt=" + loadedAt
                + ", expiresAt=" + expiresAt
                + "]";
    }
}
