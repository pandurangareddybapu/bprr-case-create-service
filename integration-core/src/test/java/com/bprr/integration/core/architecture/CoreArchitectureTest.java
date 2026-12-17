package com.bprr.integration.core.architecture;

import static com.tngtech.archunit.lang.syntax.ArchRuleDefinition.noClasses;

import com.tngtech.archunit.core.importer.ImportOption;
import com.tngtech.archunit.junit.AnalyzeClasses;
import com.tngtech.archunit.junit.ArchTest;
import com.tngtech.archunit.lang.ArchRule;

/**
 * The core must stay protocol- and vendor-neutral: no transport, persistence or Spring Boot types.
 */
@AnalyzeClasses(packages = "com.bprr.integration.core", importOptions = ImportOption.DoNotIncludeTests.class)
class CoreArchitectureTest {

    @ArchTest
    static final ArchRule coreIsProtocolNeutral = noClasses()
            .should().dependOnClassesThat().resideInAnyPackage(
                    "org.springframework.kafka..", "org.apache.kafka..", "org.springframework.web..",
                    "org.springframework.http..", "org.springframework.jdbc..", "org.springframework.boot..",
                    "jakarta.servlet..", "java.sql..", "org.springframework.security..");

    @ArchTest
    static final ArchRule coreDoesNotDependOnAdapters = noClasses()
            .should().dependOnClassesThat().resideInAnyPackage(
                    "com.bprr.integration.connector..", "com.bprr.integration.persistence..",
                    "com.bprr.integration.api..", "com.bprr.integration.mapping..",
                    "com.bprr.integration.application..");
}
