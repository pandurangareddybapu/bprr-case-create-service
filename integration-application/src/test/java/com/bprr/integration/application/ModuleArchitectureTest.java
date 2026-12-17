package com.bprr.integration.application;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/** Vendor/protocol code stays inside its adapter module and never leaks into other modules. */
@AnalyzeClasses(packages = "com.bprr.integration", importOptions = ImportOption.DoNotIncludeTests.class)
class ModuleArchitectureTest {

    @ArchTest
    static final ArchRule kafkaOnlyInKafkaConnector = noClasses()
            .that().resideOutsideOfPackage("com.bprr.integration.connector.kafka..")
            .should().dependOnClassesThat().resideInAnyPackage("org.apache.kafka..", "org.springframework.kafka..");

    @ArchTest
    static final ArchRule jdbcOnlyInPersistence = noClasses()
            .that().resideOutsideOfPackages("com.bprr.integration.persistence..", "com.bprr.integration.application..")
            .should().dependOnClassesThat().resideInAnyPackage("org.springframework.jdbc..", "java.sql..");

    @ArchTest
    static final ArchRule connectorsAreIndependent = noClasses()
            .that().resideInAPackage("com.bprr.integration.connector.http..")
            .should().dependOnClassesThat().resideInAPackage("com.bprr.integration.connector.kafka..");

    @ArchTest
    static final ArchRule apiDoesNotUseAdapters = noClasses()
            .that().resideInAPackage("com.bprr.integration.api..")
            .should().dependOnClassesThat().resideInAnyPackage("com.bprr.integration.connector..",
                    "com.bprr.integration.persistence..");
}
