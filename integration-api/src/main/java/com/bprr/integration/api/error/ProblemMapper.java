package com.bprr.integration.api.error;

import java.net.URI;

import org.springframework.http.HttpStatus;
import org.springframework.http.ProblemDetail;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;

/** Maps technical error categories to HTTP status codes and RFC 9457 problem documents. */
public final class ProblemMapper {

    private ProblemMapper() {
    }

    public static HttpStatus status(ErrorCategory category) {
        return switch (category) {
            case VALIDATION -> HttpStatus.UNPROCESSABLE_CONTENT;
            case CONTRACT -> HttpStatus.BAD_REQUEST;
            case ROUTING -> HttpStatus.NOT_FOUND;
            case AUTHENTICATION -> HttpStatus.BAD_GATEWAY;
            case AUTHORIZATION -> HttpStatus.FORBIDDEN;
            case PERMANENT -> HttpStatus.BAD_GATEWAY;
            case TRANSIENT, THROTTLING -> HttpStatus.SERVICE_UNAVAILABLE;
        };
    }

    public static ProblemDetail problem(IntegrationException error, String messageId, String correlationId,
                                        boolean deadLettered) {
        var problem = ProblemDetail.forStatusAndDetail(status(error.category()), error.getMessage());
        problem.setType(URI.create("urn:integration:error:" + error.code().toLowerCase(java.util.Locale.ROOT)));
        problem.setTitle(error.category().name());
        problem.setProperty("code", error.code());
        problem.setProperty("category", error.category().name());
        if (!error.details().isEmpty()) {
            problem.setProperty("details", error.details());
        }
        if (messageId != null) {
            problem.setProperty("messageId", messageId);
            problem.setProperty("correlationId", correlationId);
            problem.setProperty("deadLettered", deadLettered);
        }
        problem.setProperty("retryable", error.retryable());
        return problem;
    }
}
