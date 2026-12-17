package com.bprr.integration.api.security;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.convert.converter.Converter;
import org.springframework.http.HttpStatus;
import org.springframework.security.authentication.AbstractAuthenticationToken;
import org.springframework.security.config.annotation.web.builders.HttpSecurity;
import org.springframework.security.config.http.SessionCreationPolicy;
import org.springframework.security.oauth2.jwt.Jwt;
import org.springframework.security.oauth2.server.resource.authentication.JwtAuthenticationToken;
import org.springframework.security.oauth2.server.resource.authentication.JwtGrantedAuthoritiesConverter;
import org.springframework.security.web.SecurityFilterChain;
import org.springframework.security.web.authentication.HttpStatusEntryPoint;
import org.springframework.security.web.authentication.AnonymousAuthenticationFilter;

/**
 * Boundary security. Inbound callers and admin operators are authenticated independently of the service's own
 * outbound identities (configured per connector).
 * <ul>
 *     <li>{@code /api/v1/inbound/**}: any authenticated client (channel-level {@code allowed-clients} narrow it)</li>
 *     <li>{@code /api/v1/webhooks/**}: open at this layer, authenticated by per-channel HMAC signatures</li>
 *     <li>{@code /api/v1/admin/**}: {@code integration.security.admin-authority}</li>
 *     <li>actuator health/info: public; other actuator endpoints: admin</li>
 * </ul>
 */
@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(IntegrationSecurityProperties.class)
public class SecurityConfiguration {

    private static final Logger log = LoggerFactory.getLogger(SecurityConfiguration.class);

    @Bean
    SecurityFilterChain integrationSecurity(HttpSecurity http, IntegrationSecurityProperties props) {
        http.csrf(csrf -> csrf.disable())
                .sessionManagement(s -> s.sessionCreationPolicy(SessionCreationPolicy.STATELESS))
                .httpBasic(b -> b.disable())
                .formLogin(f -> f.disable());

        switch (props.mode()) {
            case "none" -> {
                log.warn("integration.security.mode=none: ALL endpoints are unauthenticated. Local development only!");
                http.authorizeHttpRequests(a -> a.anyRequest().permitAll());
                return http.build();
            }
            case "api-key" -> http
                    .addFilterBefore(new ApiKeyAuthenticationFilter(props.apiKeys()), AnonymousAuthenticationFilter.class)
                    .exceptionHandling(e -> e.authenticationEntryPoint(
                            new HttpStatusEntryPoint(HttpStatus.UNAUTHORIZED)));
            case "oauth2" -> http.oauth2ResourceServer(o -> o.jwt(jwt -> jwt.jwtAuthenticationConverter(
                    jwtConverter(props))));
            default -> throw new IllegalStateException("integration.security.mode must be oauth2, api-key or none");
        }

        http.authorizeHttpRequests(a -> a
                .requestMatchers("/actuator/health/**", "/actuator/info").permitAll()
                .requestMatchers("/api/v1/webhooks/**").permitAll()
                .requestMatchers("/api/v1/admin/**", "/actuator/**").hasAuthority(props.adminAuthority())
                .requestMatchers("/api/v1/inbound/**").authenticated()
                .requestMatchers("/error").permitAll()
                .anyRequest().denyAll());
        return http.build();
    }

    private static Converter<Jwt, AbstractAuthenticationToken> jwtConverter(IntegrationSecurityProperties props) {
        var authorities = new JwtGrantedAuthoritiesConverter();
        return jwt -> {
            String clientId = props.clientIdClaims().stream()
                    .map(jwt::getClaimAsString)
                    .filter(v -> v != null && !v.isBlank())
                    .findFirst()
                    .orElse(jwt.getSubject());
            return new JwtAuthenticationToken(jwt, authorities.convert(jwt), clientId);
        };
    }
}
