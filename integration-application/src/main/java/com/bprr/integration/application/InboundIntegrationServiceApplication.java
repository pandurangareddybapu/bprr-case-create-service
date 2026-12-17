package com.bprr.integration.application;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;
import org.springframework.scheduling.annotation.EnableScheduling;

/**
 * Standalone inbound integration service. Behaviour is defined by configuration ({@code integration.*}); this
 * runtime only assembles the modules.
 */
@SpringBootApplication(scanBasePackages = "com.bprr.integration")
@ConfigurationPropertiesScan("com.bprr.integration.application")
@EnableScheduling
public class InboundIntegrationServiceApplication {

    public static void main(String[] args) {
        SpringApplication.run(InboundIntegrationServiceApplication.class, args);
    }
}
