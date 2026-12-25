package com.template.batchconsumer.fixture;

import com.template.batchconsumer.application.port.out.CredentialLease;
import com.template.batchconsumer.application.port.out.SecretValue;

import java.time.Instant;
import java.util.Map;

public final class CredentialFixture {
    public static final String SECRET_NAME_BROKER = "broker";
    public static final String SECRET_NAME_DATABASE = "database";
    public static final String KEY_USERNAME = "username";
    public static final String KEY_PASSWORD = "password";
    public static final String KEY_TOKEN = "token";
    public static final String VALUE_USERNAME_V1 = "svc-user-v1";
    public static final String VALUE_PASSWORD_V1 = "ephemeral-secret-v1";
    public static final String VALUE_PASSWORD_V2 = "ephemeral-secret-v2";
    public static final String VALUE_TOKEN_V1 = "oauth-token-v1";
    public static final String VERSION_V1 = "v1-digest";
    public static final String VERSION_V2 = "v2-digest";
    public static final Instant LOADED_AT = Instant.parse("2026-12-26T00:00:00Z");
    public static final Instant EXPIRES_AT = Instant.parse("2026-12-26T00:15:00Z");

    private CredentialFixture() {
    }

    public static CredentialLease leaseV1(String secretName) {
        return new CredentialLease(
                secretName,
                Map.of(
                        KEY_USERNAME, new SecretValue(VALUE_USERNAME_V1),
                        KEY_PASSWORD, new SecretValue(VALUE_PASSWORD_V1)),
                VERSION_V1,
                LOADED_AT,
                EXPIRES_AT);
    }

    public static CredentialLease leaseV2(String secretName) {
        return new CredentialLease(
                secretName,
                Map.of(
                        KEY_USERNAME, new SecretValue(VALUE_USERNAME_V1),
                        KEY_PASSWORD, new SecretValue(VALUE_PASSWORD_V2)),
                VERSION_V2,
                LOADED_AT.plusSeconds(60),
                EXPIRES_AT.plusSeconds(60));
    }
}
