package com.template.batchconsumer.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

import java.nio.file.Path;

@ConfigurationProperties(prefix = "consumer.credentials")
public record CredentialProperties(
        @DefaultValue("none") Mode mode,
        @DefaultValue("broker") String brokerSecretName,
        @DefaultValue("true") boolean brokerRecycleOnRotation,
        @DefaultValue FileConfig file,
        @DefaultValue HttpConfig http) {

    public enum Mode {
        NONE, FILE, HTTP
    }

    public record FileConfig(
            @DefaultValue("/var/run/secrets/consumer") Path baseDir,
            @DefaultValue("30000") long pollIntervalMs,
            @DefaultValue("0.1") double jitterFraction,
            @DefaultValue("1000") long forceRefreshCooldownMs) {
    }

    public record HttpConfig(
            @DefaultValue("http://127.0.0.1:8200") String baseUrl,
            @DefaultValue("/v1/secret/data/{name}") String pathTemplate,
            @DefaultValue("300000") long defaultTtlMs,
            @DefaultValue("0.8") double refreshAtTtlFraction,
            @DefaultValue("0.1") double jitterFraction,
            @DefaultValue("1000") long forceRefreshCooldownMs,
            @DefaultValue("5000") long requestTimeoutMs) {
    }
}
