package com.template.batchconsumer.application.port.out;

import com.template.batchconsumer.fixture.CredentialFixture;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

@DisplayName("Credential value objects")
class CredentialModelsTest {

    @Nested
    @DisplayName("SecretValue")
    class SecretValueBehavior {
        @Test
        @DisplayName("redacts secret value in toString and compares equality by content")
        void redactsToStringAndComparesContent() {
            // Arrange
            SecretValue first = new SecretValue(CredentialFixture.VALUE_PASSWORD_V1);
            SecretValue same = new SecretValue(CredentialFixture.VALUE_PASSWORD_V1);
            SecretValue different = new SecretValue(CredentialFixture.VALUE_PASSWORD_V2);

            // Act
            String rendered = first.toString();

            // Assert
            assertThat(rendered).isEqualTo(SecretValue.REDACTED);
            assertThat(rendered).doesNotContain(CredentialFixture.VALUE_PASSWORD_V1);
            assertThat(first.expose()).isEqualTo(CredentialFixture.VALUE_PASSWORD_V1);
            assertThat(first).isEqualTo(same).isNotEqualTo(different);
        }
    }

    @Nested
    @DisplayName("CredentialLease")
    class CredentialLeaseBehavior {
        @Test
        @DisplayName("defensively copies values and never leaks secret contents in toString")
        void defensivelyCopiesValuesAndRedactsToString() {
            // Arrange
            Map<String, SecretValue> mutable = new HashMap<>();
            mutable.put(CredentialFixture.KEY_PASSWORD, new SecretValue(CredentialFixture.VALUE_PASSWORD_V1));
            CredentialLease lease = new CredentialLease(
                    CredentialFixture.SECRET_NAME_DATABASE,
                    mutable,
                    CredentialFixture.VERSION_V1,
                    CredentialFixture.LOADED_AT,
                    CredentialFixture.EXPIRES_AT);

            // Act
            mutable.put(CredentialFixture.KEY_USERNAME, new SecretValue(CredentialFixture.VALUE_USERNAME_V1));
            String rendered = lease.toString();

            // Assert
            assertThat(lease.values()).hasSize(1);
            assertThat(lease.value(CredentialFixture.KEY_PASSWORD))
                    .map(SecretValue::expose)
                    .contains(CredentialFixture.VALUE_PASSWORD_V1);
            assertThat(rendered).doesNotContain(CredentialFixture.VALUE_PASSWORD_V1);
            assertThat(lease.isExpiredAt(CredentialFixture.EXPIRES_AT.minusSeconds(1))).isFalse();
            assertThat(lease.isExpiredAt(CredentialFixture.EXPIRES_AT)).isTrue();
            assertThatThrownBy(() -> lease.values().put("extra", new SecretValue("x")))
                    .isInstanceOf(UnsupportedOperationException.class);
        }
    }
}
