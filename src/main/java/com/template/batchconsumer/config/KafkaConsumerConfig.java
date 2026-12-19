package com.template.batchconsumer.config;

import com.template.batchconsumer.application.metrics.MetricNames;
import com.template.batchconsumer.application.sample.SamplePayload;
import com.template.batchconsumer.domain.exception.NonRetryableProcessingException;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.listener.ConsumerRecordRecoverer;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.ErrorHandlingUtils;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.kafka.support.serializer.JacksonJsonSerializer;
import org.springframework.util.backoff.ExponentialBackOff;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

// This project has no Boot Kafka starter, so @KafkaListener processing needs enabling explicitly.
@EnableKafka
@EnableConfigurationProperties(SampleConsumerProperties.class)
@Configuration
public class KafkaConsumerConfig {

    public static final String HEADER_DLQ_ORIGINAL_SOURCE = "dlq.original-source";
    public static final String HEADER_DLQ_CONSUMER_ID = "dlq.consumer-id";
    public static final String HEADER_DLQ_ERROR_TYPE = "dlq.error-type";
    public static final String HEADER_DLQ_FAILED_AT = "dlq.failed-at";
    static final long SHUTDOWN_HEADROOM_MS = 2_000L;

    @Bean
    public ConsumerFactory<String, SamplePayload> sampleConsumerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            SampleConsumerProperties properties) {
        Map<String, Object> props = new HashMap<>();
        props.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ConsumerConfig.GROUP_ID_CONFIG, properties.id());
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, properties.autoOffsetReset());

        // Tolerant reader: ignore unknown producer fields on schema evolution.
        JsonMapper jsonMapper = JsonMapper.builder()
                .disable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
                .build();
        JacksonJsonDeserializer<SamplePayload> valueDeserializer =
                new JacksonJsonDeserializer<>(SamplePayload.class, jsonMapper);
        valueDeserializer.addTrustedPackages(SamplePayload.class.getPackageName());

        // Wraps the Jackson deserializer so a malformed ("poison pill") record surfaces through
        // the normal error-handler/DLT path instead of wedging the consumer on that offset.
        ErrorHandlingDeserializer<SamplePayload> errorHandlingValueDeserializer =
                new ErrorHandlingDeserializer<>(valueDeserializer);

        return new DefaultKafkaConsumerFactory<>(props, new StringDeserializer(), errorHandlingValueDeserializer);
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, SamplePayload> sampleKafkaListenerContainerFactory(
            ConsumerFactory<String, SamplePayload> sampleConsumerFactory,
            DefaultErrorHandler kafkaErrorHandler,
            SampleConsumerProperties properties) {
        ConcurrentKafkaListenerContainerFactory<String, SamplePayload> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(sampleConsumerFactory);
        factory.setCommonErrorHandler(kafkaErrorHandler);
        // Keep block timeout < container shutdown timeout < Spring lifecycle shutdown phase (25s).
        factory.getContainerProperties().setShutdownTimeout(properties.blockTimeoutMs() + SHUTDOWN_HEADROOM_MS);
        return factory;
    }

    // No Boot Kafka autoconfiguration in this project, so the DLT-publishing template used by
    // kafkaErrorHandler below is wired manually.
    @Bean
    public ProducerFactory<Object, Object> kafkaProducerFactory(
            @Value("${spring.kafka.bootstrap-servers}") String bootstrapServers) {
        Map<String, Object> props = new HashMap<>();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JacksonJsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(props);
    }

    @Bean
    public KafkaTemplate<Object, Object> kafkaTemplate(ProducerFactory<Object, Object> kafkaProducerFactory) {
        return new KafkaTemplate<>(kafkaProducerFactory);
    }

    // Retry/DLT metrics are tagged with this bean's own consumerId — a second @KafkaListener
    // needs its own kafkaErrorHandler-style bean, or its events get mislabeled under this one.
    @Bean
    public DefaultErrorHandler kafkaErrorHandler(
            KafkaTemplate<Object, Object> kafkaTemplate,
            MeterRegistry meterRegistry,
            SampleConsumerProperties properties) {

        SampleConsumerProperties.Retry retry = properties.retry();
        ExponentialBackOff backOff = new ExponentialBackOff();
        backOff.setMaxAttempts(retry.maxAttempts());
        backOff.setInitialInterval(retry.initialIntervalMs());
        backOff.setMultiplier(retry.multiplier());
        backOff.setMaxInterval(retry.maxIntervalMs());

        String consumerId = properties.id();
        String broker = properties.broker();
        DeadLetterPublishingRecoverer dltRecoverer = new DeadLetterPublishingRecoverer(kafkaTemplate);
        dltRecoverer.addHeadersFunction((record, exception) -> buildDlqHeaders(record, exception, consumerId));
        ConsumerRecordRecoverer countingRecoverer = (record, exception) -> {
            meterRegistry.counter(
                    MetricNames.MESSAGES_DEAD_LETTER,
                    MetricNames.TAG_CONSUMER, consumerId,
                    MetricNames.TAG_BROKER, broker).increment();
            dltRecoverer.accept(record, exception);
        };

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(countingRecoverer, backOff);
        errorHandler.addNotRetryableExceptions(NonRetryableProcessingException.class);
        errorHandler.setRetryListeners((record, ex, deliveryAttempt) -> {
            // Spring Kafka reports deliveryAttempt=1 on the initial failure, even when non-retryable.
            if (deliveryAttempt > 1) {
                meterRegistry.counter(
                        MetricNames.MESSAGES_RETRIED,
                        MetricNames.TAG_CONSUMER, consumerId,
                        MetricNames.TAG_BROKER, broker).increment();
            }
        });
        return errorHandler;
    }

    private Headers buildDlqHeaders(ConsumerRecord<?, ?> record, Exception exception, String consumerId) {
        // Unwrap only Spring Kafka listener/timestamp wrappers so DeserializationException keeps its type.
        Class<?> errorClass = ErrorHandlingUtils.findRootCause(exception).getClass();
        String errorType = errorClass.getSimpleName().isEmpty() ? errorClass.getName() : errorClass.getSimpleName();

        Headers headers = new RecordHeaders();
        headers.add(HEADER_DLQ_ORIGINAL_SOURCE, record.topic().getBytes(StandardCharsets.UTF_8));
        headers.add(HEADER_DLQ_CONSUMER_ID, consumerId.getBytes(StandardCharsets.UTF_8));
        headers.add(HEADER_DLQ_ERROR_TYPE, errorType.getBytes(StandardCharsets.UTF_8));
        headers.add(HEADER_DLQ_FAILED_AT, Instant.now().toString().getBytes(StandardCharsets.UTF_8));
        return headers;
    }
}
