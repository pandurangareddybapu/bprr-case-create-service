package com.bprr.integration.connector.http;

import org.springframework.http.client.ClientHttpRequestInterceptor;

/** Creates an interceptor obtaining OAuth2 client-credentials tokens for a client registration. */
@FunctionalInterface
public interface OAuth2InterceptorFactory {

    ClientHttpRequestInterceptor create(String registrationId);

    static OAuth2InterceptorFactory unavailable() {
        return registrationId -> {
            throw new IllegalStateException("auth.type 'oauth2' requires spring.security.oauth2.client.registration."
                    + registrationId + " with authorization-grant-type client_credentials");
        };
    }
}
