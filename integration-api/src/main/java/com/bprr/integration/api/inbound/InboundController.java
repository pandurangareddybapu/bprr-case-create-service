package com.bprr.integration.api.inbound;

import java.io.IOException;
import java.io.InputStream;
import java.security.Principal;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;

import jakarta.servlet.http.HttpServletRequest;

import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RestController;

import com.bprr.integration.api.error.ProblemMapper;
import com.bprr.integration.core.definition.IntegrationDefinitions;
import com.bprr.integration.core.error.ErrorCategory;
import com.bprr.integration.core.error.IntegrationException;
import com.bprr.integration.core.message.InboundRequest;
import com.bprr.integration.core.message.StandardHeaders;
import com.bprr.integration.core.pipeline.MessageProcessor;
import com.bprr.integration.core.pipeline.ProcessingResult;
import com.bprr.integration.core.spi.InboundChannelAdapter;

/**
 * Generic, versioned inbound HTTP contract. One endpoint serves every configured {@code rest} / {@code webhook}
 * channel, so adding an integration needs configuration only.
 * <ul>
 *     <li>{@code POST /api/v1/inbound/{channel}} – authenticated callers (OAuth2 JWT or API key)</li>
 *     <li>{@code POST /api/v1/webhooks/{channel}} – external providers, authenticated by HMAC signature</li>
 * </ul>
 * Request headers: {@code X-Correlation-Id}, {@code Idempotency-Key}, {@code X-Message-Type},
 * {@code X-Schema-Version} (all optional unless the route requires them).
 * Responses: {@code 200} with the reply document, {@code 202} when the route produces no reply, {@code 409} for a
 * duplicate still in progress, RFC 9457 problem details for errors.
 */
@RestController
public class InboundController {

    public static final String REST = "rest";
    public static final String WEBHOOK = "webhook";

    /** Never propagated into the pipeline (credentials and hop-by-hop headers). */
    private static final Set<String> DROPPED_HEADERS = Set.of("authorization", "proxy-authorization", "cookie",
            "x-api-key", "host", "content-length", "connection", "transfer-encoding", "keep-alive", "upgrade",
            "te", "trailer", "expect");

    private final MessageProcessor processor;
    private final IntegrationDefinitions definitions;
    private final WebhookSignatureVerifier webhookVerifier;

    public InboundController(MessageProcessor processor, IntegrationDefinitions definitions,
                             WebhookSignatureVerifier webhookVerifier) {
        this.processor = processor;
        this.definitions = definitions;
        this.webhookVerifier = webhookVerifier;
    }

    @PostMapping(path = "/api/v1/inbound/{channelId}", produces = {MediaType.APPLICATION_JSON_VALUE,
            MediaType.APPLICATION_PROBLEM_JSON_VALUE})
    public ResponseEntity<Object> receive(@PathVariable String channelId, HttpServletRequest request,
                                          Principal principal) throws IOException {
        requireChannelType(channelId, REST);
        byte[] body = readBody(channelId, request);
        return toResponse(processor.process(new InboundRequest(channelId, body, headers(request),
                principal == null ? null : principal.getName(), "rest")));
    }

    @PostMapping(path = "/api/v1/webhooks/{channelId}", produces = {MediaType.APPLICATION_JSON_VALUE,
            MediaType.APPLICATION_PROBLEM_JSON_VALUE})
    public ResponseEntity<Object> webhook(@PathVariable String channelId, HttpServletRequest request)
            throws IOException {
        requireChannelType(channelId, WEBHOOK);
        byte[] body = readBody(channelId, request);
        var settings = webhookVerifier.settings(channelId);
        webhookVerifier.verify(channelId, request.getHeader(settings.signatureHeader()), body);
        return toResponse(processor.process(new InboundRequest(channelId, body, headers(request),
                "webhook:" + channelId, "webhook")));
    }

    private ResponseEntity<Object> toResponse(ProcessingResult result) {
        var builder = switch (result) {
            case ProcessingResult.Completed c -> ResponseEntity.status(c.reply() == null ? HttpStatus.ACCEPTED
                    : HttpStatus.OK);
            case ProcessingResult.Duplicate d -> ResponseEntity.status(d.originalInProgress() ? HttpStatus.CONFLICT
                    : HttpStatus.OK);
            case ProcessingResult.Failed f -> ResponseEntity.status(ProblemMapper.status(f.error().category()));
        };
        builder.header("X-Message-Id", result.messageId()).header("X-Correlation-Id", result.correlationId());
        Object body = switch (result) {
            case ProcessingResult.Completed c when c.reply() != null -> c.reply();
            case ProcessingResult.Completed c -> status("ACCEPTED", c);
            case ProcessingResult.Duplicate d -> {
                var doc = status("DUPLICATE", d);
                doc.put("originalMessageId", d.originalMessageId());
                yield doc;
            }
            case ProcessingResult.Failed f -> ProblemMapper.problem(f.error(), f.messageId(), f.correlationId(),
                    f.deadLettered());
        };
        if (result instanceof ProcessingResult.Failed) {
            builder.contentType(MediaType.APPLICATION_PROBLEM_JSON);
        } else {
            builder.contentType(MediaType.APPLICATION_JSON);
        }
        return builder.body(body);
    }

    private static Map<String, Object> status(String status, ProcessingResult result) {
        var doc = new LinkedHashMap<String, Object>();
        doc.put("status", status);
        doc.put("messageId", result.messageId());
        doc.put("correlationId", result.correlationId());
        return doc;
    }

    private void requireChannelType(String channelId, String type) {
        var channel = definitions.channel(channelId).filter(c -> type.equals(c.type()));
        if (channel.isEmpty()) {
            throw new IntegrationException(ErrorCategory.ROUTING, "UNKNOWN_CHANNEL",
                    "No " + type + " channel '" + channelId + "'");
        }
    }

    private byte[] readBody(String channelId, HttpServletRequest request) throws IOException {
        long limit = definitions.channel(channelId).orElseThrow().maxPayloadSize().toBytes();
        if (request.getContentLengthLong() > limit) {
            throw new IntegrationException(ErrorCategory.VALIDATION, "PAYLOAD_TOO_LARGE",
                    "Payload exceeds the limit of " + limit + " bytes");
        }
        try (InputStream in = request.getInputStream()) {
            byte[] body = in.readNBytes((int) Math.min(Integer.MAX_VALUE - 8, limit + 1));
            if (body.length > limit) {
                throw new IntegrationException(ErrorCategory.VALIDATION, "PAYLOAD_TOO_LARGE",
                        "Payload exceeds the limit of " + limit + " bytes");
            }
            return body;
        }
    }

    private static Map<String, String> headers(HttpServletRequest request) {
        var headers = new LinkedHashMap<String, String>();
        for (String name : Collections.list(request.getHeaderNames())) {
            String normalised = StandardHeaders.normalise(name);
            if (!DROPPED_HEADERS.contains(normalised)) {
                headers.put(normalised, request.getHeader(name));
            }
        }
        return headers;
    }

    /** Declares the {@code rest} channel type. */
    public static InboundChannelAdapter restChannelType() {
        return () -> REST;
    }

    /** Declares the {@code webhook} channel type. */
    public static InboundChannelAdapter webhookChannelType() {
        return () -> WEBHOOK;
    }
}
