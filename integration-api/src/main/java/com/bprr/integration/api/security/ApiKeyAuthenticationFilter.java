package com.bprr.integration.api.security;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.List;
import java.util.Map;

import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;

import org.springframework.security.authentication.UsernamePasswordAuthenticationToken;
import org.springframework.security.core.authority.AuthorityUtils;
import org.springframework.security.core.context.SecurityContextHolder;
import org.springframework.web.filter.OncePerRequestFilter;

/**
 * Authenticates callers presenting {@code X-API-Key}. Keys are compared as SHA-256 digests in constant time;
 * the authenticated principal name is the configured client id.
 */
final class ApiKeyAuthenticationFilter extends OncePerRequestFilter {

    static final String HEADER = "X-API-Key";

    private record Client(String clientId, byte[] digest, List<String> authorities) {
    }

    private final List<Client> clients;

    ApiKeyAuthenticationFilter(Map<String, IntegrationSecurityProperties.ApiKeyClient> apiKeys) {
        this.clients = apiKeys.entrySet().stream()
                .filter(e -> e.getValue().key() != null && !e.getValue().key().isBlank())
                .map(e -> new Client(e.getKey(), sha256(e.getValue().key()), e.getValue().authorities()))
                .toList();
    }

    @Override
    protected void doFilterInternal(HttpServletRequest request, HttpServletResponse response, FilterChain chain)
            throws ServletException, IOException {
        String presented = request.getHeader(HEADER);
        if (presented != null) {
            byte[] digest = sha256(presented);
            Client match = null;
            for (Client client : clients) {
                if (MessageDigest.isEqual(client.digest(), digest)) {
                    match = client;
                }
            }
            if (match == null) {
                response.sendError(HttpServletResponse.SC_UNAUTHORIZED);
                return;
            }
            var authentication = UsernamePasswordAuthenticationToken.authenticated(match.clientId(), null,
                    AuthorityUtils.createAuthorityList(match.authorities()));
            var context = SecurityContextHolder.createEmptyContext();
            context.setAuthentication(authentication);
            SecurityContextHolder.setContext(context);
        }
        chain.doFilter(request, response);
    }

    private static byte[] sha256(String value) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(value.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException(e);
        }
    }
}
