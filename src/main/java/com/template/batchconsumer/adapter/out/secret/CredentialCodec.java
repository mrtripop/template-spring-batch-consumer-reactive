package com.template.batchconsumer.adapter.out.secret;

import com.template.batchconsumer.application.port.out.SecretValue;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;
import java.util.stream.Collectors;

final class CredentialCodec {
    private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();

    private CredentialCodec() {
    }

    static ParsedPayload parseJson(String rawJson) {
        JsonNode root = JSON_MAPPER.readTree(rawJson);
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("Credential JSON payload must be a JSON object");
        }
        Optional<Duration> ttl = extractTtl(root);
        Map<String, SecretValue> values = extractSecretValues(unwrapDataNode(root));
        return new ParsedPayload(values, ttl);
    }

    static String computeVersion(Map<String, SecretValue> values) {
        TreeMap<String, SecretValue> sorted = new TreeMap<>(values);
        MessageDigest digest = sha256();
        for (Map.Entry<String, SecretValue> entry : sorted.entrySet()) {
            digest.update(entry.getKey().getBytes(StandardCharsets.UTF_8));
            digest.update((byte) '=');
            digest.update(entry.getValue().expose().getBytes(StandardCharsets.UTF_8));
            digest.update((byte) '\n');
        }
        return HexFormat.of().formatHex(digest.digest());
    }

    private static Map<String, SecretValue> extractSecretValues(JsonNode secretObject) {
        return secretObject.properties().stream()
                .filter(entry -> entry.getValue() != null
                        && entry.getValue().isValueNode()
                        && !entry.getValue().isNull())
                .collect(Collectors.toUnmodifiableMap(
                        Map.Entry::getKey,
                        entry -> new SecretValue(entry.getValue().asString())));
    }

    // Supports flat JSON (AWS/GCP), single-wrapped {"data":{...}} (Vault KV v1), and nested {"data":{"data":{...}}} (Vault KV v2).
    private static JsonNode unwrapDataNode(JsonNode root) {
        JsonNode firstData = root.get(SecretAdapterConstants.FIELD_DATA);
        if (firstData == null || !firstData.isObject()) {
            return root;
        }
        JsonNode nestedData = firstData.get(SecretAdapterConstants.FIELD_DATA);
        if (nestedData == null || !nestedData.isObject()) {
            return firstData;
        }
        return nestedData;
    }

    private static Optional<Duration> extractTtl(JsonNode root) {
        JsonNode ttlNode = root.has(SecretAdapterConstants.FIELD_LEASE_DURATION)
                ? root.get(SecretAdapterConstants.FIELD_LEASE_DURATION)
                : root.get(SecretAdapterConstants.FIELD_TTL_SECONDS);
        if (ttlNode == null || !ttlNode.isNumber()) {
            return Optional.empty();
        }
        long seconds = ttlNode.asLong();
        if (seconds <= SecretAdapterConstants.MIN_TTL_SECONDS) {
            return Optional.empty();
        }
        return Optional.of(Duration.ofSeconds(seconds));
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance(SecretAdapterConstants.SHA_256_ALGORITHM);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(SecretAdapterConstants.SHA_256_ALGORITHM + " algorithm unavailable", ex);
        }
    }

    record ParsedPayload(Map<String, SecretValue> values, Optional<Duration> ttl) {
    }
}
