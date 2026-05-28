package com.github.kvn299.model.events.input;

import com.github.kvn299.functions.DeviceTwinProcessFunction;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;

import java.io.Serializable;
import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
@JsonIgnoreProperties(ignoreUnknown = true)
public class SflowEvent implements Serializable {

    /**
     * Static mapping from sFlow agent IP addresses to router node IDs.
     * Based on the lab topology defined in dev.clab.yml:
     * - srl1: 172.20.20.10 (ethernet-1/4)
     * - srl2: 172.20.20.11 (ethernet-1/4)
     * - srl3: 172.20.20.12 (ethernet-1/3)
     * - srl4: 172.20.20.13 (ethernet-1/4)
     * In production, this could be loaded from configuration or inferred via gNMI/LLDP data.
     */
    private static final Map<String, String> SAMPLER_ADDRESS_TO_NODE_ID = Map.of(
            "172.20.20.10", "srl1",
            "172.20.20.11", "srl2",
            "172.20.20.12", "srl3",
            "172.20.20.13", "srl4"
    );

    // Identification

    /**
     * The raw IP address of the router that sent the sample (e.g., "172.20.20.10").
     * This is the sFlow agent address.
     */
    private String samplerAddress;

    /**
     * Derived field: Mapped from samplerAddress to device name (e.g., "172.20.20.10" -> "srl1").
     * Used as the key for Flink (keyBy) to route events to the correct virtual router.
     * Set automatically when samplerAddress is deserialized from JSON.
     */
    private String nodeId;

    // Time

    /**
     * Event timestamp in milliseconds, derived from GoFlow2's time_flow_start_ns (nanoseconds).
     * Represents when the packet was sampled by the router.
     * Preferred over time_received_ns because it's independent of collector latency.
     * The deserializer converts from nanoseconds to milliseconds to match Flink's internal
     * time representation and avoid unit-related bugs when working with timers and watermarks.
     * Note: For sFlow packet sampling, start and end timestamps are identical since a packet has no duration.
     */
    private long timestamp;

    // 5-Tuple (Flow Key)

    /**
     * Source IP address of the sampled packet.
     */
    @JsonProperty("src_addr")
    private String srcIp;

    /**
     * Destination IP address of the sampled packet.
     */
    @JsonProperty("dst_addr")
    private String dstIp;

    /**
     * Source port of the sampled packet (for TCP/UDP).
     */
    @JsonProperty("src_port")
    private int srcPort;

    /**
     * Destination port of the sampled packet (for TCP/UDP).
     */
    @JsonProperty("dst_port")
    private int dstPort;

    /**
     * Protocol name as string (e.g., TCP, UDP, ICMP).
     * GoFlow2 converts the protocol number to a readable string.
     */
    @JsonProperty("proto")
    private String protocol;

    // Metrics

    /**
     * Size of the sampled packet in bytes (including headers).
     */
    @JsonProperty("bytes")
    private long packetBytes;

    /**
     * Sampling rate configured on the router -> used as a multiplier to estimate total traffic volume.
     * Example: If samplingRate = 100, each sample represents ~100 packets
     */
    @JsonProperty("sampling_rate")
    private int samplingRate;

    // Path Information

    /**
     * Interface index of the ingress interface.
     * The mapping to interface name (e.g., "ethernet-1/1") happens later in the {@link DeviceTwinProcessFunction} using gNMI state (ifIndex lookup).
     */
    @JsonProperty("in_if")
    private long ingressIfIndex;

    /**
     * Interface index of the egress interface.
     * Used for path validation against FIB lookup results.
     */
    @JsonProperty("out_if")
    private long egressIfIndex;

    // Layer 2

    /**
     * Source MAC address from the sampled packet/MAC address of the direct predecessor hop.
     * Can be used for link-level validation.
     */
    @JsonProperty("src_mac")
    private String srcMac;

    /**
     * Destination MAC address from the sampled packet.
     * This should match the ingress interface's MAC address on this router.
     */
    @JsonProperty("dst_mac")
    private String dstMac;

    // Ethernet Type

    /**
     * Ethernet type as string (e.g., IPv4, IPv6, ARP).
     */
    @JsonProperty("etype")
    private String etherType;

    /**
     * Jackson setter that reads from JSON field "time_flow_start_ns" (nanoseconds) and converts to milliseconds for internal storage.
     */
    @SuppressWarnings("unused")
    @JsonProperty("time_flow_start_ns")
    public void setTimestampFromNanoseconds(long timeFlowStartNs) {
        this.timestamp = timeFlowStartNs / 1_000_000L;
    }

    /**
     * Jackson setter that reads from JSON field "sampler_address" and also derives the nodeId by mapping the IP address to the router name.
     */
    @SuppressWarnings("unused")
    @JsonProperty("sampler_address")
    public void setSamplerAddressAndDeriveNodeId(String samplerAddress) {
        this.samplerAddress = samplerAddress;
        this.nodeId = SAMPLER_ADDRESS_TO_NODE_ID.getOrDefault(samplerAddress, samplerAddress);
    }

    /**
     * Generates a unique flow identifier based on the 5-tuple.
     * Format: "srcIp|srcPort|dstIp|dstPort|protocol"
     * Uses pipe (|) as delimiter to avoid conflicts with IPv6 colons.
     * Used as the key for aggregation in the tumbling window.
     */
    public String getFlowId() {
        return String.format("%s|%d|%s|%d|%s", srcIp, srcPort, dstIp, dstPort, protocol);
    }
}
