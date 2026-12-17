package com.bprr.integration.mapping;

import tools.jackson.databind.JsonNode;
import tools.jackson.databind.node.ObjectNode;

/** Minimal dot-path helpers ({@code a.b.c}) for building nested JSON objects. */
final class JsonPaths {

    private JsonPaths() {
    }

    static void set(ObjectNode root, String path, JsonNode value) {
        String[] parts = path.split("\\.");
        ObjectNode current = root;
        for (int i = 0; i < parts.length - 1; i++) {
            JsonNode child = current.get(parts[i]);
            current = child instanceof ObjectNode childObject ? childObject : current.putObject(parts[i]);
        }
        current.set(parts[parts.length - 1], value);
    }

    static void remove(ObjectNode root, String path) {
        String[] parts = path.split("\\.");
        JsonNode current = root;
        for (int i = 0; i < parts.length - 1; i++) {
            current = current.get(parts[i]);
            if (current == null) {
                return;
            }
        }
        if (current instanceof ObjectNode object) {
            object.remove(parts[parts.length - 1]);
        }
    }
}
