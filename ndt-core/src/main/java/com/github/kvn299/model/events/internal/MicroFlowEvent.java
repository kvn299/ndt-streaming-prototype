package com.github.kvn299.model.events.internal;

import com.github.kvn299.model.events.EventType;
import com.github.kvn299.model.events.UnifiedNdtEvent;
import com.github.kvn299.model.events.input.monitoring.InterfaceTrafficRateEvent;
import lombok.*;

import java.io.Serializable;

/**
 * Represents an aggregated flow record produced by a tumbling window.
 * <p>
 * MicroFlowEvents are the result of aggregating multiple SflowEvents within a fixed time window (e.g., 10 seconds).
 * They provide:
 * <p>
 * 1. **Reduced load**: Instead of processing every sFlow sample individually, the DeviceTwinProcessFunction receives
 * one event per flow per window.
 * <p>
 * 2. **Delta metrics**: The aggregated values represent traffic in the window period, enabling bandwidth calculations
 * (bytes/window_duration = throughput). Though this is also supplied through some of the gNMI metrics (see {@link InterfaceTrafficRateEvent}).
 * <p>
 * 3. **Stable validation**: Aggregation smooths out sampling gaps, reducing false positives in forwarding validation.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class MicroFlowEvent implements UnifiedNdtEvent, Serializable {
    // Flow Identification

    /**
     * Unique identifier for this flow, derived from the 5-tuple.
     * Format: "srcIp|srcPort|dstIp|dstPort|protocol"
     * Used for correlation with VHEs and FlowContext lookups.
     */
    private String flowId;

    /**
     * The device (router) that observed this flow.
     * Derived from the samplerAddress of the underlying SflowEvents.
     * Used as the key for routing to the correct DeviceTwinProcessFunction instance/subtask.
     */
    private String nodeId;

    // 5-Tuple

    /**
     * Source IP address of the flow.
     */
    private String srcIp;

    /**
     * Destination IP address of the flow.
     */
    private String dstIp;

    /**
     * Source port of the flow.
     */
    private int srcPort;

    /**
     * Destination port of the flow.
     */
    private int dstPort;

    /**
     * Protocol name (e.g., "TCP", "UDP", "ICMP").
     */
    private String protocol;

    // MAC Addresses

    /**
     * Source MAC address (MAC of the previous hop).
     * "Last Sample Wins" strategy.
     */
    private String srcMac;

    /**
     * Destination MAC address (Ingress MAC of the current device).
     * "Last Sample Wins" strategy.
     */
    private String dstMac;

    // Aggregated Metrics

    /**
     * Estimated total bytes observed in this window, based on the sampling rate.
     * Calculated as: sum(packetBytes * samplingRate) for all samples in the window.
     */
    private long estimatedBytes;

    /**
     * Estimated total packets observed in this window, based on the sampling rate.
     * Calculated as: count(samples) * samplingRate.
     */
    private long estimatedPackets;

    /**
     * Number of raw sFlow samples that were aggregated into this MicroFlowEvent.
     */
    private long sampleCount;

    /*
     * Interface Information
     *
     * Design Decision: "Last Sample Wins"
     * Under normal conditions, both ingress and egress interfaces remain stable for a given flow (5-tuple):
     * - Egress: ECMP uses hash-based selection on the 5-tuple, so the same flow always exits via the same interface.
     * - Ingress: Upstream routers also use ECMP, so a flow consistently arrives on the same interface.
     * If the routing changes during the 10s window (e.g. link failure, topology updates), samples from different
     * interfaces (old path vs. new path) may arrive.
     *
     * To reflect the CURRENT network state, we always use the interface indices from the very last sample in the window.
     *
     * Reasoning (explanation for egress interface):
     * 1. To forward the NDT Event correctly, we need the <em>current</em> next hop. Using the old interface might
     *    send the event to a link that is already down.
     * 2. The Digital Twin should show the current state of the network.
     *
     * Trade-off (explanation for egress interface):
     * Bytes that were sent via the old interface (Interface A) in the first few seconds are counted for the new
     * interface (Interface B). This small error is accepted to guarantee that the path continues correctly.
     */

    /**
     * Interface index of the ingress interface (from the last sample in the window).
     */
    private long ingressIfIndex;

    /**
     * Interface index of the egress interface as reported by the router (from the last sample in the window).
     * Used for validation by comparing against the expected egress interface from the FIB lookup.
     */
    private long egressIfIndex;

    // Time

    /**
     * Start of the aggregation window in milliseconds.
     */
    private long windowStart;

    /**
     * End of the aggregation window in milliseconds.
     */
    private long windowEnd;

    @Override
    public String getNodeId() {
        return nodeId;
    }

    /**
     * Returns the window end time as the event timestamp.
     * For aggregated events, the end of the window represents when the aggregation completed.
     * This is better, because you can't just rely on the last sample in a window having the highest/latest timestamp.
     * The window, however, is always increasing. Also, the data can be plotted more easily in the UI.
     */
    @Override
    public long getTimestamp() {
        return windowEnd;
    }

    @Override
    public EventType getEventType() {
        return EventType.SFLOW;
    }

    /**
     * Calculate the duration of this micro-flow window in milliseconds.
     */
    public long getWindowDurationMs() {
        return windowEnd - windowStart;
    }

    /**
     * Calculate the throughput in bits per second based on aggregated bytes and window duration.
     */
    public double getThroughputBps() {
        long durationMs = getWindowDurationMs();
        if (durationMs <= 0) {
            return 0;
        }
        return (estimatedBytes * 8.0 * 1000) / durationMs;
    }
}
