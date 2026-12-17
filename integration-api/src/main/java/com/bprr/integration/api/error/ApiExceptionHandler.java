package com.bprr.integration.api.error;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ProblemDetail;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;

/** Errors raised before/outside the pipeline (unknown channel, signature, auth, persistence outages). */
@RestControllerAdvice
public class ApiExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(ApiExceptionHandler.class);

    @ExceptionHandler(IntegrationException.class)
    ResponseEntity<ProblemDetail> integration(IntegrationException e) {
        HttpStatus status = switch (e.category()) {
            case AUTHENTICATION -> HttpStatus.UNAUTHORIZED;
            case VALIDATION -> "PAYLOAD_TOO_LARGE".equals(e.code()) ? HttpStatus.CONTENT_TOO_LARGE
                    : ProblemMapper.status(e.category());
            default -> ProblemMapper.status(e.category());
        };
        var problem = ProblemMapper.problem(e, null, null, false);
        problem.setStatus(status.value());
        return ResponseEntity.status(status).contentType(MediaType.APPLICATION_PROBLEM_JSON).body(problem);
    }

    @ExceptionHandler(org.springframework.dao.DataAccessException.class)
    ResponseEntity<ProblemDetail> persistence(org.springframework.dao.DataAccessException e) {
        log.error("Operational store unavailable", e);
        var problem = ProblemMapper.problem(new IntegrationException(ErrorCategory.TRANSIENT, "STORE_UNAVAILABLE",
                "Operational store unavailable, retry later"), null, null, false);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .contentType(MediaType.APPLICATION_PROBLEM_JSON).body(problem);
    }
}
