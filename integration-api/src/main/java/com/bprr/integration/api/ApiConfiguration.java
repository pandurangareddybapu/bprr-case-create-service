package com.bprr.integration.api;

import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;

import com.bprr.integration.api.inbound.InboundController;
import com.bprr.integration.api.inbound.WebhookSignatureVerifier;
import com.bprr.integration.core.spi.InboundChannelAdapter;

/** Beans of the HTTP API layer. */
@Configuration(proxyBeanMethods = false)
public class ApiConfiguration {

    @Bean
    WebhookSignatureVerifier webhookSignatureVerifier(Environment environment) {
        return new WebhookSignatureVerifier(Binder.get(environment));
    }

    @Bean
    InboundChannelAdapter restChannelType() {
        return InboundController.restChannelType();
    }

    @Bean
    InboundChannelAdapter webhookChannelType() {
        return InboundController.webhookChannelType();
    }
}
