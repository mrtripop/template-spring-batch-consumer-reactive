package com.template.batchconsumer.application.logging;

import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.template.batchconsumer.domain.model.ProcessingOutcome;

import java.util.Map;

public final class CanonicalLogFormatter {
    public static final String FIELD_CANONICAL = "canonical";
    public static final String FIELD_CONSUMER_ID = "consumerId";
    public static final String FIELD_BROKER = "broker";
    public static final String FIELD_SOURCE = "source";
    public static final String FIELD_MESSAGE_ID = "messageId";
    public static final String FIELD_ROUTING_KEY = "routingKey";
    public static final String FIELD_OUTCOME = "outcome";
    public static final String FIELD_DURATION_MS = "durationMs";
    public static final String FIELD_ERROR_TYPE = "errorType";
    public static final String FIELD_ERROR_MESSAGE = "errorMessage";
    public static final String FIELD_ATTRS = "attrs";

    private static final char[] HEX_DIGITS = "0123456789abcdef".toCharArray();

    private CanonicalLogFormatter() {
    }

    public static String format(
            String broker,
            MessageEnvelope<?> envelope,
            ProcessingOutcome outcome,
            long durationMs,
            Throwable error) {
        StringBuilder builder = new StringBuilder(256);
        builder.append('{');
        appendBooleanField(builder, FIELD_CANONICAL, true);
        appendStringField(builder, FIELD_CONSUMER_ID, envelope.consumerId());
        appendStringField(builder, FIELD_BROKER, broker);
        appendStringField(builder, FIELD_SOURCE, envelope.source());
        appendStringField(builder, FIELD_MESSAGE_ID, envelope.messageId());
        if (envelope.routingKey() != null) {
            appendStringField(builder, FIELD_ROUTING_KEY, envelope.routingKey());
        }
        appendStringField(builder, FIELD_OUTCOME, outcome.name());
        appendNumberField(builder, FIELD_DURATION_MS, durationMs);
        if (error != null) {
            Class<?> errorClass = error.getClass();
            String errorType = errorClass.getSimpleName().isEmpty() ? errorClass.getName() : errorClass.getSimpleName();
            appendStringField(builder, FIELD_ERROR_TYPE, errorType);
            String errorMessage = error.getMessage() == null ? "" : error.getMessage();
            appendStringField(builder, FIELD_ERROR_MESSAGE, errorMessage);
        }
        if (!envelope.attributes().isEmpty()) {
            appendMapField(builder, FIELD_ATTRS, envelope.attributes());
        }
        builder.append('}');
        return builder.toString();
    }

    private static void appendBooleanField(StringBuilder builder, String name, boolean value) {
        appendJsonString(builder, name);
        builder.append(':').append(value);
    }

    private static void appendStringField(StringBuilder builder, String name, String value) {
        builder.append(',');
        appendJsonString(builder, name);
        builder.append(':');
        appendJsonString(builder, value);
    }

    private static void appendNumberField(StringBuilder builder, String name, long value) {
        builder.append(',');
        appendJsonString(builder, name);
        builder.append(':').append(value);
    }

    private static void appendMapField(StringBuilder builder, String name, Map<String, String> entries) {
        builder.append(',');
        appendJsonString(builder, name);
        builder.append(":{");
        boolean first = true;
        for (Map.Entry<String, String> entry : entries.entrySet()) {
            if (!first) {
                builder.append(',');
            }
            first = false;
            appendJsonString(builder, entry.getKey());
            builder.append(':');
            appendJsonString(builder, entry.getValue());
        }
        builder.append('}');
    }

    private static void appendJsonString(StringBuilder builder, String value) {
        if (value == null) {
            builder.append("null");
            return;
        }
        builder.append('"');
        for (int i = 0; i < value.length(); i++) {
            char ch = value.charAt(i);
            switch (ch) {
                case '"' -> builder.append("\\\"");
                case '\\' -> builder.append("\\\\");
                case '\b' -> builder.append("\\b");
                case '\f' -> builder.append("\\f");
                case '\n' -> builder.append("\\n");
                case '\r' -> builder.append("\\r");
                case '\t' -> builder.append("\\t");
                default -> {
                    if (ch < 0x20) {
                        builder.append("\\u00")
                                .append(HEX_DIGITS[(ch >> 4) & 0xF])
                                .append(HEX_DIGITS[ch & 0xF]);
                    } else {
                        builder.append(ch);
                    }
                }
            }
        }
        builder.append('"');
    }
}
