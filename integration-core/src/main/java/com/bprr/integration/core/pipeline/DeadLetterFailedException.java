package com.bprr.integration.core.pipeline;

import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;

/**
 * Thrown when a failed message could not be parked on its dead-letter destination. The inbound adapter must not
 * acknowledge the message (e.g. let the Kafka container retry / use its own DLT) so nothing is lost.
 */
public class DeadLetterFailedException extends IntegrationException {

    private final IntegrationException original;

    public DeadLetterFailedException(IntegrationException original, Throwable cause) {
        super(ErrorCategory.TRANSIENT, "DEAD_LETTER_FAILED",
                "Dead-lettering failed after processing error [" + original.code() + "]: " + cause.getMessage(),
                cause);
        this.original = original;
    }

    public IntegrationException original() {
        return original;
    }
}
