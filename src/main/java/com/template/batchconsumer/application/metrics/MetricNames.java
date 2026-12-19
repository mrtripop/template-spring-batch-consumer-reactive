package com.template.batchconsumer.application.metrics;

import java.util.Set;

/** Shared Micrometer metric/tag names, so production code and tests reference one source. */
public final class MetricNames {

    public static final String MESSAGES_PROCESSED = "consumer.messages.processed";
    public static final String PROCESSING_DURATION = "consumer.processing.duration";
    public static final String MESSAGES_RETRIED = "consumer.messages.retried";
    public static final String MESSAGES_DEAD_LETTER = "consumer.messages.dead_letter";

    public static final String TAG_CONSUMER = "consumer";
    public static final String TAG_BROKER = "broker";
    public static final String TAG_OUTCOME = "outcome";

    public static final Set<String> ALLOWED_TAGS = Set.of(TAG_CONSUMER, TAG_BROKER, TAG_OUTCOME);

    private MetricNames() {
    }
}
