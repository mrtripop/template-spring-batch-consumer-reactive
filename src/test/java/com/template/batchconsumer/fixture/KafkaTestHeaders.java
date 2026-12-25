package com.template.batchconsumer.fixture;

import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

import java.nio.charset.StandardCharsets;

import static org.assertj.core.api.Assertions.assertThat;

public final class KafkaTestHeaders {
    private KafkaTestHeaders() {
    }

    public static String readHeader(Headers headers, String name) {
        Header header = headers.lastHeader(name);
        assertThat(header).as("header '%s'", name).isNotNull();
        return new String(header.value(), StandardCharsets.UTF_8);
    }
}
