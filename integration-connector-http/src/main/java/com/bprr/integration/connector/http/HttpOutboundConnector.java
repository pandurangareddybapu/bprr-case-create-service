package com.bprr.integration.connector.http;

import java.io.IOException;
import java.net.SocketTimeoutException;
import java.net.http.HttpTimeoutException;
import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatusCode;
import org.springframework.http.MediaType;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.spi.DeliveryRequest;
import com.bprr.integration.core.spi.DeliveryResult;
import com.bprr.integration.core.spi.OutboundConnector;

import tools.jackson.core.JacksonException;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.StringNode;

/**
 * Single-attempt HTTP delivery with status-code based failure classification:
 * <ul>
 *     <li>2xx: success, JSON response captured (non-JSON text captured as a string)</li>
 *     <li>401 AUTHENTICATION, 403 AUTHORIZATION, 429 THROTTLING (retried)</li>
 *     <li>408 and 5xx (except 501/505): TRANSIENT (retried)</li>
 *     <li>other 4xx, 501, 505: PERMANENT</li>
 *     <li>I/O errors and timeouts: TRANSIENT</li>
 * </ul>
 */
final class HttpOutboundConnector implements OutboundConnector {

    private static final int MAX_ERROR_BODY = 500;

    private final String name;
    private final RestClient restClient;
    private final HttpConnectorSettings settings;
    private final ObjectMapper objectMapper;

    HttpOutboundConnector(String name, RestClient restClient, HttpConnectorSettings settings,
                          ObjectMapper objectMapper) {
        this.name = name;
        this.restClient = restClient;
        this.settings = settings;
        this.objectMapper = objectMapper;
    }

    @Override
    public String name() {
        return name;
    }

    @Override
    public String type() {
        return HttpConnectorFactory.TYPE;
    }

    @Override
    public DeliveryResult deliver(DeliveryRequest request) {
        String path = request.destination() != null ? request.destination()
                : settings.path() != null ? settings.path() : "";
        HttpMethod method = HttpMethod.valueOf(settings.method());
        try {
            var spec = restClient.method(method).uri(path).accept(MediaType.APPLICATION_JSON)
                    .headers(h -> request.headers().forEach((k, v) -> {
                        if (isSafeHeaderValue(v)) {
                            h.set(k, v);
                        }
                    }));
            if (method != HttpMethod.GET && method != HttpMethod.DELETE && method != HttpMethod.HEAD) {
                byte[] payload = request.hasRawBody() ? request.rawBody()
                        : request.body() == null ? new byte[0] : objectMapper.writeValueAsBytes(request.body());
                spec = spec.contentType(MediaType.APPLICATION_JSON).body(payload);
            }
            return spec.exchange((req, response) -> {
                byte[] body = response.getBody().readAllBytes();
                HttpStatusCode status = response.getStatusCode();
                if (status.is2xxSuccessful()) {
                    var metadata = new LinkedHashMap<String, Object>();
                    metadata.put("status", status.value());
                    metadata.put("path", path);
                    return DeliveryResult.of(parse(body), metadata);
                }
                throw classify(status.value(), body, path);
            }, true);
        } catch (IntegrationException e) {
            throw e;
        } catch (ResourceAccessException e) {
            boolean timeout = e.getCause() instanceof SocketTimeoutException
                    || e.getCause() instanceof HttpTimeoutException;
            throw new IntegrationException(ErrorCategory.TRANSIENT, timeout ? "HTTP_TIMEOUT" : "HTTP_CONNECTION_FAILED",
                    "Calling " + name + " " + method + " " + path + " failed: " + e.getMessage(), e);
        } catch (RuntimeException e) {
            if (e.getCause() instanceof IOException) {
                throw new IntegrationException(ErrorCategory.TRANSIENT, "HTTP_IO_ERROR", e.getMessage(), e);
            }
            throw new IntegrationException(ErrorCategory.PERMANENT, "HTTP_CLIENT_ERROR",
                    "Calling " + name + " failed: " + e.getMessage(), e);
        }
    }

    private JsonNode parse(byte[] body) {
        if (body.length == 0) {
            return null;
        }
        try {
            return objectMapper.readTree(body);
        } catch (JacksonException e) {
            return StringNode.valueOf(new String(body, StandardCharsets.UTF_8));
        }
    }

    private IntegrationException classify(int status, byte[] body, String path) {
        String snippet = new String(body, 0, Math.min(body.length, MAX_ERROR_BODY), StandardCharsets.UTF_8);
        String message = name + " responded " + status + " for " + path;
        List<String> details = snippet.isBlank() ? List.of() : List.of(snippet);
        ErrorCategory category = switch (status) {
            case 401 -> ErrorCategory.AUTHENTICATION;
            case 403 -> ErrorCategory.AUTHORIZATION;
            case 429 -> ErrorCategory.THROTTLING;
            case 408, 425 -> ErrorCategory.TRANSIENT;
            case 501, 505 -> ErrorCategory.PERMANENT;
            default -> status >= 500 ? ErrorCategory.TRANSIENT : ErrorCategory.PERMANENT;
        };
        return new IntegrationException(category, "HTTP_" + status, message, details);
    }

    private static boolean isSafeHeaderValue(String value) {
        return value != null && !value.startsWith("b64:") && value.chars().noneMatch(c -> c == '\r' || c == '\n');
    }

    Map<String, Object> describe() {
        return Map.of("baseUrl", settings.baseUrl(), "method", settings.method(), "auth", settings.auth().type());
    }
}
