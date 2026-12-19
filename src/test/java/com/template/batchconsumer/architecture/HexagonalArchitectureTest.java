package com.template.batchconsumer.architecture;

import com.template.batchconsumer.Application;
import com.tngtech.archunit.core.domain.JavaClasses;
import com.tngtech.archunit.core.importer.ClassFileImporter;
import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.lang.ArchRule;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.stream.Stream;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;
import static com.tngtech.archunit.library.Architectures.layeredArchitecture;

@DisplayName("Hexagonal architecture boundaries")
class HexagonalArchitectureTest {
    static final String BASE_PACKAGE = Application.class.getPackageName();

    static final String DOMAIN_PACKAGE = BASE_PACKAGE + ".domain";
    static final String APPLICATION_PACKAGE = BASE_PACKAGE + ".application";
    private static final String ADAPTER_IN_PACKAGE = BASE_PACKAGE + ".adapter.in";
    private static final String ADAPTER_OUT_PACKAGE = BASE_PACKAGE + ".adapter.out";
    private static final String CONFIG_PACKAGE = BASE_PACKAGE + ".config";

    private static final String[] FRAMEWORK_AND_BROKER_PACKAGES = {
            "org.springframework..",
            "org.apache.kafka..",
            "io.r2dbc..",
            "reactor.kafka..",
            "com.rabbitmq..",
            "org.springframework.amqp..",
            "software.amazon.awssdk..",
            "io.awspring.."
    };

    private static final String[] DOMAIN_FORBIDDEN_PACKAGES = Stream.concat(
            Arrays.stream(FRAMEWORK_AND_BROKER_PACKAGES),
            Stream.of("io.micrometer..", "org.slf4j..", "reactor.."))
            .toArray(String[]::new);

    private static final String DOMAIN_LAYER = "Domain";
    private static final String APPLICATION_LAYER = "Application";
    private static final String ADAPTER_IN_LAYER = "AdapterIn";
    private static final String ADAPTER_OUT_LAYER = "AdapterOut";
    private static final String CONFIG_LAYER = "Config";

    private final JavaClasses classes = new ClassFileImporter()
            .withImportOption(ImportOption.Predefined.DO_NOT_INCLUDE_TESTS)
            .importPackages(BASE_PACKAGE);

    @Test
    @DisplayName("layers only depend in the allowed direction")
    void hexagonalLayersRespectDependencyDirection() {
        ArchRule rule = layeredArchitecture()
                .consideringOnlyDependenciesInLayers()
                .layer(DOMAIN_LAYER).definedBy(DOMAIN_PACKAGE + "..")
                .layer(APPLICATION_LAYER).definedBy(APPLICATION_PACKAGE + "..")
                .layer(ADAPTER_IN_LAYER).definedBy(ADAPTER_IN_PACKAGE + "..")
                .layer(ADAPTER_OUT_LAYER).definedBy(ADAPTER_OUT_PACKAGE + "..")
                .layer(CONFIG_LAYER).definedBy(CONFIG_PACKAGE + "..")

                .whereLayer(DOMAIN_LAYER).mayOnlyBeAccessedByLayers(APPLICATION_LAYER, ADAPTER_IN_LAYER, ADAPTER_OUT_LAYER, CONFIG_LAYER)
                .whereLayer(APPLICATION_LAYER).mayOnlyBeAccessedByLayers(ADAPTER_IN_LAYER, ADAPTER_OUT_LAYER, CONFIG_LAYER)
                .whereLayer(ADAPTER_IN_LAYER).mayOnlyBeAccessedByLayers(CONFIG_LAYER)
                .whereLayer(ADAPTER_OUT_LAYER).mayOnlyBeAccessedByLayers(CONFIG_LAYER)
                .whereLayer(CONFIG_LAYER).mayNotBeAccessedByAnyLayer()
                .allowEmptyShould(true);

        rule.check(classes);
    }

    @Test
    @DisplayName("application stays framework-agnostic except observability facades")
    void applicationDependsOnlyOnDomainAndObservabilityFacades() {
        ArchRule rule = noClasses()
                .that().resideInAPackage(APPLICATION_PACKAGE + "..")
                .should().dependOnClassesThat()
                .resideInAnyPackage(FRAMEWORK_AND_BROKER_PACKAGES)
                .because("application must stay framework- and broker-agnostic except for "
                        + "cross-cutting observability facades (Micrometer/SLF4J) and Reactor")
                .allowEmptyShould(true);

        rule.check(classes);
    }

    @Test
    @DisplayName("domain stays pure from frameworks, brokers, reactive, and observability libraries")
    void domainStaysPureFromFrameworksAndBrokers() {
        ArchRule rule = noClasses()
                .that().resideInAPackage(DOMAIN_PACKAGE + "..")
                .should().dependOnClassesThat()
                .resideInAnyPackage(DOMAIN_FORBIDDEN_PACKAGES)
                .because("domain must remain pure Java without framework, broker, reactive, or observability dependencies")
                .allowEmptyShould(false);

        rule.check(classes);
    }

    @Test
    @DisplayName("adapter.in never bypasses ports to reach adapter.out directly")
    void adapterInDoesNotDependOnAdapterOutDirectly() {
        ArchRule rule = noClasses()
                .that().resideInAPackage(ADAPTER_IN_PACKAGE + "..")
                .should().dependOnClassesThat()
                .resideInAPackage(ADAPTER_OUT_PACKAGE + "..")
                .because("adapter.in must reach adapter.out functionality only through "
                        + "application.port.out interfaces")
                .allowEmptyShould(true);

        rule.check(classes);
    }
}
