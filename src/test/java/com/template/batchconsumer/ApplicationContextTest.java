package com.template.batchconsumer;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.env.Environment;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@DisplayName("Application context")
class ApplicationContextTest {
    private static final String DEFAULT_APPLICATION_PORT = "8080";
    private static final String EXPECTED_MANAGEMENT_PORT = "8081";

    @Autowired
    private Environment environment;

    @Test
    @DisplayName("the full Spring context loads")
    void contextLoads() {
    }

    @Test
    @DisplayName("management server port is isolated from the application port by default")
    void managementServerPortIsIsolatedByDefault() {
        String managementPort = environment.getProperty("management.server.port");
        String applicationPort = environment.getProperty("server.port", DEFAULT_APPLICATION_PORT);

        assertThat(managementPort).isEqualTo(EXPECTED_MANAGEMENT_PORT);
        assertThat(managementPort).isNotEqualTo(applicationPort);
    }
}
