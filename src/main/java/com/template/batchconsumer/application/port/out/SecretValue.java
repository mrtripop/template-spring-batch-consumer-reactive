package com.template.batchconsumer.application.port.out;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Objects;

public final class SecretValue {
    public static final String REDACTED = "[REDACTED]";

    private final String value;

    public SecretValue(String value) {
        this.value = Objects.requireNonNull(value, "secret value must not be null");
    }

    public String expose() {
        return value;
    }

    @Override
    public String toString() {
        return REDACTED;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof SecretValue that)) {
            return false;
        }
        // Constant-time comparison avoids timing leaks on secret equality checks.
        return MessageDigest.isEqual(
                this.value.getBytes(StandardCharsets.UTF_8),
                that.value.getBytes(StandardCharsets.UTF_8));
    }

    @Override
    public int hashCode() {
        return value.hashCode();
    }
}
