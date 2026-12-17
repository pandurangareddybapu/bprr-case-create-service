package com.bprr.integration.connector.http;

import org.springframework.beans.factory.ObjectProvider;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.security.authentication.AnonymousAuthenticationToken;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.oauth2.client.AuthorizedClientServiceOAuth2AuthorizedClientManager;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClientManager;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClientProviderBuilder;
import org.springframework.security.oauth2.client.OAuth2AuthorizedClientService;
import org.springframework.security.oauth2.client.registration.ClientRegistrationRepository;
import org.springframework.security.oauth2.client.web.client.OAuth2ClientHttpRequestInterceptor;
import org.springframework.web.client.RestClient;

import com.bprr.integration.core.definition.IntegrationDefinitions;

import tools.jackson.databind.ObjectMapper;

/**
 * Contributes the {@code http} connector type when this module is on the class path.
 */
@AutoConfiguration(afterName = {
        "org.springframework.boot.restclient.autoconfigure.RestClientAutoConfiguration",
        "org.springframework.boot.security.oauth2.client.autoconfigure.OAuth2ClientAutoConfiguration"})
@ConditionalOnClass(RestClient.class)
@ConditionalOnBean(IntegrationDefinitions.class)
public class HttpConnectorAutoConfiguration {

    @Bean
    HttpConnectorFactory httpConnectorFactory(Environment environment,
                                              ObjectProvider<RestClient.Builder> restClientBuilder,
                                              ObjectProvider<OAuth2InterceptorFactory> oauth2,
                                              ObjectMapper objectMapper) {
        return new HttpConnectorFactory(Binder.get(environment), restClientBuilder,
                oauth2.getIfAvailable(OAuth2InterceptorFactory::unavailable), objectMapper);
    }

    /** OAuth2 client-credentials support for outbound calls, active when client registrations are configured. */
    @Configuration(proxyBeanMethods = false)
    @ConditionalOnClass(OAuth2ClientHttpRequestInterceptor.class)
    @ConditionalOnBean(ClientRegistrationRepository.class)
    static class OAuth2Support {

        @Bean
        @ConditionalOnMissingBean(name = "integrationAuthorizedClientManager")
        OAuth2AuthorizedClientManager integrationAuthorizedClientManager(ClientRegistrationRepository registrations,
                                                                         OAuth2AuthorizedClientService clients) {
            var manager = new AuthorizedClientServiceOAuth2AuthorizedClientManager(registrations, clients);
            manager.setAuthorizedClientProvider(OAuth2AuthorizedClientProviderBuilder.builder()
                    .clientCredentials()
                    .build());
            return manager;
        }

        @Bean
        OAuth2InterceptorFactory oauth2InterceptorFactory(OAuth2AuthorizedClientManager integrationAuthorizedClientManager) {
            var principal = new AnonymousAuthenticationToken("integration-service", "integration-service",
                    AuthorityUtils.createAuthorityList("ROLE_INTEGRATION_SERVICE"));
            return registrationId -> {
                var interceptor = new OAuth2ClientHttpRequestInterceptor(integrationAuthorizedClientManager);
                interceptor.setClientRegistrationIdResolver(request -> registrationId);
                interceptor.setPrincipalResolver(request -> principal);
                return interceptor;
            };
        }
    }
}
