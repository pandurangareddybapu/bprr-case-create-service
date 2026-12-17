package com.bprr.integration.core.definition;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Declarative, versionable payload mapping.
 *
 * @param base   expression producing the starting document (e.g. {@code payload}); empty object when absent
 * @param fields ordered map of target path (dot notation, e.g. {@code case.title}) to expression
 * @param remove target paths removed after mapping
 */
public record TransformDefinition(String base, Map<String, String> fields, List<String> remove) {

    public TransformDefinition {
        fields = fields == null ? Map.of() : java.util.Collections.unmodifiableMap(new LinkedHashMap<>(fields));
        remove = remove == null ? List.of() : List.copyOf(remove);
    }

    public boolean isEmpty() {
        return (base == null || base.isBlank()) && fields.isEmpty() && remove.isEmpty();
    }
}
