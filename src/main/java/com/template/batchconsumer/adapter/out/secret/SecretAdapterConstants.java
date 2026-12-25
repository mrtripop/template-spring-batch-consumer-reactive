package com.template.batchconsumer.adapter.out.secret;

final class SecretAdapterConstants {
    static final String FIELD_DATA = "data";
    static final String FIELD_LEASE_DURATION = "lease_duration";
    static final String FIELD_TTL_SECONDS = "ttl_seconds";

    static final String JSON_EXTENSION = ".json";
    static final String HIDDEN_FILE_PREFIX = ".";
    static final String NAME_PLACEHOLDER = "{name}";
    static final String SHA_256_ALGORITHM = "SHA-256";
    static final String FILE_POLLER_THREAD_NAME = "credential-file-poller";

    static final double MIN_FRACTION = 0.0;
    static final double MAX_FRACTION = 1.0;
    static final double BASE_JITTER_MULTIPLIER = 1.0;
    static final long MIN_DELAY_MS = 1L;
    static final long MIN_TTL_SECONDS = 0L;

    private SecretAdapterConstants() {
    }
}
