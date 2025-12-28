package com.github.kvn299.model.domain;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

/**
 * Used by DeviceTwinProcessFunction to aggregate statistics from multiple MicroFlowEvents based on flowId (5-tupel)
 * and manage validation timers for expected VirtualHopEvents.
 */
@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class FlowContext implements Serializable {

    /**
     * Unique identifier for this flow (5-tuple).
     */
    private String flowId;

    /**
     * Event Time of the first packet observed for this flow.
     * Necessary for calculation of flow duration (e.g. for UI).
     */
    private long firstSeenTimestamp;

    /**
     * Timestamp of the most recent MicroFlow observed for this flowId.
     * Necessary for calculation of flow duration (e.g. for UI).
     * Can also be used in downstream systems (e.g. UI) to determine if a flow should be considered "stale".
     */
    private long lastSeenTimestamp;

    /**
     * Accumulated total bytes observed for this flow across all MicroFlowEvents (estimated).
     */
    private long totalBytes;

    /**
     * Accumulated total packets observed for this flow across all MicroFlowEvents (estimated).
     */
    private long totalPackets;

    /**
     * Timestamp of the active validation timer (event time) or 0 if no timer is active.
     * Used to track if a validation timer has been registered for this flow (there is only one timer per flow at a time).
     * Used to manage the "expectation" state for this flow:
     * <p>
     * When a VirtualHopEvent arrives, a timer is registered (or updated/extended) to monitor path continuity.
     * When a MicroFlowEvent arrives, the timer is deleted. This confirms that the flow successfully reached this hop.
     */
    private long validationTimerTimestamp;
}
