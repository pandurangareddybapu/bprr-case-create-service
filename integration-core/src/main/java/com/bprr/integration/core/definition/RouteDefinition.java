package com.bprr.integration.core.definition;

import java.util.List;

/**
 * Technical flow for one kind of message: validate, de-duplicate, transform, deliver, reply, dead-letter.
 * Routes contain no business logic: only declarative mediation steps.
 */
public record RouteDefinition(String description, String messageType, ValidationDefinition validation,
                              IdempotencyDefinition idempotency, TransformDefinition transform,
                              List<TargetDefinition> targets, ReplyDefinition reply, DeadLetterDefinition deadLetter,
                              Boolean retainPayload) {

    public RouteDefinition {
        validation = validation == null ? ValidationDefinition.NONE : validation;
        idempotency = idempotency == null ? IdempotencyDefinition.DISABLED : idempotency;
        targets = targets == null ? List.of() : List.copyOf(targets);
        reply = reply == null ? ReplyDefinition.DISABLED : reply;
        retainPayload = retainPayload != null && retainPayload;
    }

    public boolean isRetainPayload() {
        return retainPayload;
    }
}
