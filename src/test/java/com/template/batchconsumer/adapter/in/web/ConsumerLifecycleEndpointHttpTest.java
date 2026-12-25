package com.template.batchconsumer.adapter.in.web;

import com.template.batchconsumer.fixture.SampleFixture;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalManagementPort;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.http.MediaType;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.web.reactive.server.WebTestClient;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.boot.test.context.SpringBootTest.WebEnvironment.RANDOM_PORT;

@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
@SpringBootTest(webEnvironment = RANDOM_PORT, properties = "management.server.port=0")
@DisplayName("Consumer lifecycle endpoint (real HTTP)")
class ConsumerLifecycleEndpointHttpTest {
    private static final String CONSUMERS_PATH = "/actuator/consumers";
    private static final String HEALTH_LIVENESS_PATH = "/actuator/health/liveness";
    private static final String HEALTH_READINESS_PATH = "/actuator/health/readiness";
    private static final String STATUS_JSON_PATH = "$.status";
    private static final String STATUS_UP = "UP";

    @LocalServerPort
    private int applicationPort;

    @LocalManagementPort
    private int managementPort;

    private WebTestClient applicationClient;
    private WebTestClient managementClient;

    @BeforeEach
    void setUp() {
        applicationClient = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + applicationPort)
                .build();
        managementClient = WebTestClient.bindToServer()
                .baseUrl("http://localhost:" + managementPort)
                .build();
    }

    @Nested
    @DisplayName("consumer lifecycle endpoint on management port")
    class ConsumerLifecycle {

        @Test
        @DisplayName("GET the consumer list returns 200 with the sample consumer")
        void getConsumersListReturnsOkWithSampleConsumer() {
            managementClient.get().uri(CONSUMERS_PATH)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$[0].consumerId").isEqualTo(SampleFixture.CONSUMER_ID)
                    .jsonPath("$[0].state").exists();
        }

        @Test
        @DisplayName("GET a single known consumer returns 200 with its status")
        void getSingleConsumerStatusReturnsOkWithConsumerId() {
            managementClient.get().uri(CONSUMERS_PATH + "/{id}", SampleFixture.CONSUMER_ID)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath("$.consumerId").isEqualTo(SampleFixture.CONSUMER_ID)
                    .jsonPath("$.state").exists();
        }

        @Test
        @DisplayName("POST an action for a known consumer returns 200")
        void postActionOverHttpReturnsOk() {
            managementClient.post()
                    .uri(CONSUMERS_PATH + "/{id}/{action}",
                            SampleFixture.CONSUMER_ID, ConsumerLifecycleEndpoint.Action.RESUME.name())
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("{}")
                    .exchange()
                    .expectStatus().isOk();
        }

        @Test
        @DisplayName("GET an unknown consumer returns 404")
        void getUnknownConsumerIdReturnsNotFound() {
            managementClient.get().uri(CONSUMERS_PATH + "/{id}", SampleFixture.UNKNOWN_CONSUMER_ID)
                    .exchange()
                    .expectStatus().isNotFound();
        }

        @Test
        @DisplayName("POST an action for an unknown consumer returns 404")
        void postActionForUnknownConsumerIdReturnsNotFound() {
            managementClient.post()
                    .uri(CONSUMERS_PATH + "/{id}/{action}",
                            SampleFixture.UNKNOWN_CONSUMER_ID, ConsumerLifecycleEndpoint.Action.PAUSE.name())
                    .contentType(MediaType.APPLICATION_JSON)
                    .bodyValue("{}")
                    .exchange()
                    .expectStatus().isNotFound();
        }
    }

    @Nested
    @DisplayName("management port isolation and Kubernetes probes")
    class ManagementPortAndProbes {

        @Test
        @DisplayName("actuator endpoints are not exposed on the application port")
        void actuatorIsNotExposedOnApplicationPort() {
            assertThat(managementPort).isNotEqualTo(applicationPort);

            applicationClient.get().uri(CONSUMERS_PATH)
                    .exchange()
                    .expectStatus().isNotFound();
        }

        @Test
        @DisplayName("GET liveness probe returns 200 UP on the management port")
        void livenessProbeReturnsUp() {
            managementClient.get().uri(HEALTH_LIVENESS_PATH)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath(STATUS_JSON_PATH).isEqualTo(STATUS_UP);
        }

        @Test
        @DisplayName("GET readiness probe returns 200 UP on the management port")
        void readinessProbeReturnsUp() {
            managementClient.get().uri(HEALTH_READINESS_PATH)
                    .exchange()
                    .expectStatus().isOk()
                    .expectBody()
                    .jsonPath(STATUS_JSON_PATH).isEqualTo(STATUS_UP);
        }
    }
}
