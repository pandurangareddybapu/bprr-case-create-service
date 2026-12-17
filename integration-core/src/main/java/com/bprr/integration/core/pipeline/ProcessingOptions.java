package com.bprr.integration.core.pipeline;

/**
 * @param skipIdempotency bypass duplicate detection (authorised replay)
 * @param replayOf        id of the execution being replayed, becomes the causation id
 */
public record ProcessingOptions(boolean skipIdempotency, String replayOf) {

    public static final ProcessingOptions DEFAULT = new ProcessingOptions(false, null);

    public static ProcessingOptions replay(String originalMessageId) {
        return new ProcessingOptions(true, originalMessageId);
    }
}
