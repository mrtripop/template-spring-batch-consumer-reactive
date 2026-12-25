package com.template.batchconsumer.adapter.out.secret;

import com.template.batchconsumer.application.port.out.SecretValue;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Duration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;
import java.util.TreeMap;

final class CredentialCodec {
    private static final String FIELD_DATA = "data";
    private static final String FIELD_LEASE_DURATION = "lease_duration";
    private static final String FIELD_TTL_SECONDS = "ttl_seconds";

    private static final JsonMapper JSON_MAPPER = JsonMapper.builder().build();

    private CredentialCodec() {
    }

    static ParsedPayload parseJson(String rawJson) {
        JsonNode root = JSON_MAPPER.readTree(rawJson);
        if (root == null || !root.isObject()) {
            throw new IllegalArgumentException("Credential JSON payload must be a JSON object");
        }
        Optional<Duration> ttl = extractTtl(root);
        JsonNode secretObject = unwrapDataNode(root);
        Map<String, SecretValue> values = new LinkedHashMap<>();
        secretObject.properties().forEach(entry -> {
            JsonNode valueNode = entry.getValue();
            if (valueNode != null && valueNode.isValueNode() && !valueNode.isNull()) {
                values.put(entry.getKey(), new SecretValue(valueNode.asString()));
            }
        });
        return new ParsedPayload(Map.copyOf(values), ttl);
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

    private static JsonNode unwrapDataNode(JsonNode root) {
        JsonNode firstData = root.get(FIELD_DATA);
        if (firstData != null && firstData.isObject()) {
            JsonNode nestedData = firstData.get(FIELD_DATA);
            if (nestedData != null && nestedData.isObject()) {
                return nestedData;
            }
            return firstData;
        }
        return root;
    }

    private static Optional<Duration> extractTtl(JsonNode root) {
        JsonNode ttlNode = root.has(FIELD_LEASE_DURATION)
                ? root.get(FIELD_LEASE_DURATION)
                : root.get(FIELD_TTL_SECONDS);
        if (ttlNode != null && ttlNode.isNumber()) {
            long seconds = ttlNode.asLong();
            if (seconds > 0) {
                return Optional.of(Duration.ofSeconds(seconds));
            }
        }
        return Optional.empty();
    }

    private static MessageDigest sha256() {
        try {
            return MessageDigest.getInstance("SHA-256");
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 algorithm unavailable", ex);
        }
    }

    record ParsedPayload(Map<String, SecretValue> values, Optional<Duration> ttl) {
    }
}
