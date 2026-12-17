package com.bprr.integration.core.error;

import java.util.List;

/**
 * The single exception type crossing module boundaries. Adapters translate vendor/protocol exceptions into it so
 * that the pipeline can classify failures without knowing which protocol produced them.
 */
public class IntegrationException extends RuntimeException {

    private final ErrorCategory category;
    private final String code;
    private final List<String> details;
    private final boolean retryable;

    public IntegrationException(ErrorCategory category, String code, String message) {
        this(category, code, message, List.of(), null, category.retryable());
    }

    public IntegrationException(ErrorCategory category, String code, String message, Throwable cause) {
        this(category, code, message, List.of(), cause, category.retryable());
    }

    public IntegrationException(ErrorCategory category, String code, String message, List<String> details) {
        this(category, code, message, details, null, category.retryable());
    }

    protected IntegrationException(ErrorCategory category, String code, String message, List<String> details,
                                   Throwable cause, boolean retryable) {
        super(message, cause);
        this.category = category;
        this.code = code;
        this.details = details == null ? List.of() : List.copyOf(details);
        this.retryable = retryable;
    }

    /** Same classification but explicitly not eligible for an immediate retry (e.g. circuit open). */
    public static IntegrationException nonRetryable(ErrorCategory category, String code, String message, Throwable cause) {
        return new IntegrationException(category, code, message, List.of(), cause, false);
    }

    public ErrorCategory category() {
        return category;
    }

    public String code() {
        return code;
    }

    public List<String> details() {
        return details;
    }

    public boolean retryable() {
        return retryable;
    }

    /** Wraps any throwable into an {@link IntegrationException}, keeping existing classifications. */
    public static IntegrationException wrap(Throwable t) {
        if (t instanceof IntegrationException ie) {
            return ie;
        }
        return new IntegrationException(ErrorCategory.TRANSIENT, "UNCLASSIFIED",
                t.getClass().getSimpleName() + ": " + t.getMessage(), t);
    }
}
