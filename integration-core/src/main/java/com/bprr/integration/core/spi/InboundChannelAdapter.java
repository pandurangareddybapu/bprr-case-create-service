package com.bprr.integration.core.spi;

import java.util.Map;

/**
 * Marker/SPI for inbound transports. Each adapter declares the channel type it serves so configuration can be
 * validated at start-up, and reports runtime status for operational views.
 */
public interface InboundChannelAdapter {

    String type();

    /** Channel id to a short runtime status (e.g. RUNNING, STOPPED). */
    default Map<String, String> status() {
        return Map.of();
    }
}
