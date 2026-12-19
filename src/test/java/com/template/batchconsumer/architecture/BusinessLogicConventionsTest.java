package com.template.batchconsumer.architecture;

import com.template.batchconsumer.application.port.in.MessageProcessor;
import com.template.batchconsumer.domain.model.MessageEnvelope;
import com.tngtech.archunit.core.domain.JavaClass;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.domain.JavaField;
import com.tngtech.archunit.core.domain.JavaModifier;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchCondition;
import com.tngtech.archunit.lang.ArchRule;
import com.tngtech.archunit.lang.ConditionEvents;
import com.tngtech.archunit.lang.SimpleConditionEvent;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.slf4j.LoggerFactory;

import java.util.List;

import static com.tngtech.archunit.core.domain.AccessTarget.Predicates.declaredIn;
import static com.tngtech.archunit.core.domain.JavaAccess.Predicates.target;
import static com.tngtech.archunit.core.domain.properties.HasName.Predicates.name;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.classes;
import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static org.assertj.core.api.Assertions.assertThatCode;

@DisplayName("Business logic conventions")
class BusinessLogicConventionsTest {

    private static final String APPLICATION_PACKAGE_TREE = HexagonalArchitectureTest.APPLICATION_PACKAGE + "..";
    private static final String APPLICATION_SERVICE_PACKAGE = HexagonalArchitectureTest.APPLICATION_PACKAGE + ".service..";
    private static final String APPLICATION_LOGGING_PACKAGE = HexagonalArchitectureTest.APPLICATION_PACKAGE + ".logging..";
    private static final String DOMAIN_MODEL_PACKAGE = HexagonalArchitectureTest.DOMAIN_PACKAGE + ".model..";
    private static final String ATTRIBUTES_METHOD = "attributes";

    private final JavaClasses classes = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages(HexagonalArchitectureTest.BASE_PACKAGE);

    @Nested
    @DisplayName("MessageProcessor implementations")
    class MessageProcessorConventions {

        @Test
        @DisplayName("concrete MessageProcessor implementations reside in the application layer")
        void concreteMessageProcessorsResideInApplicationLayer() {
            // Arrange & Act
            ArchRule rule = classes()
                    .that().implement(MessageProcessor.class)
                    .and().areNotInterfaces()
                    .and().doNotHaveModifier(JavaModifier.ABSTRACT)
                    .should().resideInAPackage(APPLICATION_PACKAGE_TREE)
                    .because("message processors hold broker-agnostic business logic and belong in the application layer")
                    .allowEmptyShould(false);

            // Assert
            rule.check(classes);
        }

        @Test
        @DisplayName("MessageProcessor implementations do not depend on LoggerFactory")
        void messageProcessorsDoNotDependOnLoggerFactory() {
            // Arrange & Act
            ArchRule rule = noClasses()
                    .that().implement(MessageProcessor.class)
                    .should().dependOnClassesThat().areAssignableTo(LoggerFactory.class)
                    .because("orchestration owns the Canonical Log Line; processors must not emit scattered noise logs")
                    .allowEmptyShould(false);

            // Assert
            rule.check(classes);
        }
    }

    @Nested
    @DisplayName("Broker neutrality")
    class BrokerNeutrality {

        @Test
        @DisplayName("application classes outside service and logging never access MessageEnvelope.attributes()")
        void applicationOutsideServiceAndLoggingDoesNotReadBrokerAttributes() {
            // Arrange
            assertThatCode(() -> MessageEnvelope.class.getDeclaredMethod(ATTRIBUTES_METHOD))
                    .doesNotThrowAnyException();
            ArchRule rule = noClasses()
                    .that().resideInAPackage(APPLICATION_PACKAGE_TREE)
                    .and().resideOutsideOfPackages(APPLICATION_SERVICE_PACKAGE, APPLICATION_LOGGING_PACKAGE)
                    .should().accessTargetWhere(
                            target(declaredIn(MessageEnvelope.class).and(name(ATTRIBUTES_METHOD))))
                    .because("envelope attributes carry broker-specific metadata and must stay out of business logic")
                    .allowEmptyShould(false);

            // Act & Assert
            rule.check(classes);
        }
    }

    @Nested
    @DisplayName("Domain model immutability")
    class DomainModelImmutability {

        @Test
        @DisplayName("all types in domain.model are immutable")
        void domainModelTypesAreImmutable() {
            // Arrange & Act
            ArchRule rule = classes()
                    .that().resideInAPackage(DOMAIN_MODEL_PACKAGE)
                    .should(beImmutable())
                    .because("domain model types cross reactive and thread boundaries and must be immutable")
                    .allowEmptyShould(false);

            // Assert
            rule.check(classes);
        }

        private static ArchCondition<JavaClass> beImmutable() {
            return new ArchCondition<>("be immutable (record or only final non-static fields)") {
                @Override
                public void check(JavaClass item, ConditionEvents events) {
                    if (item.isRecord()) {
                        return;
                    }
                    List<String> mutableFields = item.getFields().stream()
                            .filter(field -> !field.getModifiers().contains(JavaModifier.STATIC))
                            .filter(field -> !field.getModifiers().contains(JavaModifier.FINAL))
                            .map(JavaField::getName)
                            .toList();
                    if (!mutableFields.isEmpty()) {
                        String message = String.format(
                                "Type %s has non-final instance field(s): %s",
                                item.getName(),
                                String.join(", ", mutableFields));
                        events.add(SimpleConditionEvent.violated(item, message));
                    }
                }
            };
        }
    }
}
