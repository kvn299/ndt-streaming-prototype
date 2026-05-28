package com.github.kvn299.model.events;

/**
 * Base interface for node events in the NDT
 * This interface provides a unified type for handling different event sources within the NDT:
 * - GnmiEvents (config, monitoring, topology data)
 * - TrafficEvents (aggregated micro-flows)
 * - VirtualHopEvents (forwarding event in the NDT)
 * All events must identify their originating network device which may be real or virtual via getNodeId and provide a
 * timestamp for event-time processing in Flink.
 */
public interface UnifiedNdtEvent {
    String getNodeId();

    long getTimestamp();

    EventType getEventType();
}
