package com.github.kvn299.model.events.input;

import com.github.kvn299.model.events.EventType;
import com.github.kvn299.model.events.UnifiedNdtEvent;
import com.github.kvn299.model.events.input.config.*;
import com.github.kvn299.model.events.input.monitoring.*;
import com.github.kvn299.model.events.input.topology.InterfaceOperStateEvent;
import com.github.kvn299.model.events.input.topology.LldpNeighborsEvent;
import com.github.kvn299.model.events.input.topology.SubinterfaceOperStateEvent;
import lombok.Getter;
import lombok.Setter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonSubTypes;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonTypeInfo;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.io.Serializable;
import java.util.Map;

/**
 * Base class for all gNMI events
 * Uses Jackson polymorphic deserialization based on field "name"
 * Uses "Object" to support different kinds of JSON encodings
 */
@JsonTypeInfo(
        use = JsonTypeInfo.Id.NAME,
        include = JsonTypeInfo.As.EXISTING_PROPERTY,
        property = "name",
        visible = true
)
@JsonSubTypes({
        // Monitoring events
        @JsonSubTypes.Type(value = InterfaceTrafficRateEvent.class, name = "interface_traffic_rate"),
        @JsonSubTypes.Type(value = SubinterfaceStatsEvent.class, name = "subinterface_stats"),
        @JsonSubTypes.Type(value = IcmpStatsEvent.class, name = "icmp_stats"),
        @JsonSubTypes.Type(value = PlatformMemoryEvent.class, name = "platform_memory"),
        @JsonSubTypes.Type(value = PlatformCpuEvent.class, name = "platform_cpu"),
        // Config events
        @JsonSubTypes.Type(value = InterfaceAdminStateEvent.class, name = "interface_admin_state"),
        @JsonSubTypes.Type(value = InterfacePortSpeedEvent.class, name = "interface_port_speed"),
        @JsonSubTypes.Type(value = InterfaceIfIndexEvent.class, name = "interface_ifindex"),
        @JsonSubTypes.Type(value = SubinterfaceAdminStateEvent.class, name = "subinterface_admin_state"),
        @JsonSubTypes.Type(value = InterfaceIpv4AddressEvent.class, name = "interface_ipv4_address"),
        @JsonSubTypes.Type(value = AftIpv4EntryEvent.class, name = "aft_ipv4_entry"),
        @JsonSubTypes.Type(value = RouteTableNextHopGroupEvent.class, name = "route_table_next_hop_group"),
        @JsonSubTypes.Type(value = RouteTableNextHopEvent.class, name = "route_table_next_hop"),
        @JsonSubTypes.Type(value = SystemNameEvent.class, name = "system_name"),
        // Topology events
        @JsonSubTypes.Type(value = InterfaceOperStateEvent.class, name = "interface_oper_state"),
        @JsonSubTypes.Type(value = SubinterfaceOperStateEvent.class, name = "subinterface_oper_state"),
        @JsonSubTypes.Type(value = LldpNeighborsEvent.class, name = "lldp_neighbors"),
})
@JsonIgnoreProperties(ignoreUnknown = true)
@Getter
@Setter
public abstract class GnmiEvent implements UnifiedNdtEvent, Serializable {
    // Note on counter64/Long:
    // SR Linux YANG models use counter64 (unsigned 64-bit), but Java long/Long (signed 64-bit) is used here
    // Theoretically BigInteger would be correct, but Long is pragmatic because:
    // - Overflow is practically impossible for network counters
    // - Flink's serializers handle Long natively
    // - Industry standard (Prometheus, InfluxDB, etc.) use signed 64-bit integers
    // - Delta calculations (for rates) work within Long range

    @NotNull
    protected String name; // string

    /**
     * Event timestamp in milliseconds.
     * gNMIc provides timestamps in nanoseconds, but the Jackson setter converts them to milliseconds to match Flink's
     * internal time representation and avoid unit-related bugs when working with timers, watermarks and event-time processing.
     */
    protected long timestamp; // counter64

    /**
     * Jackson setter that reads the timestamp field (nanoseconds from gNMIc) and converts to milliseconds for internal storage.
     */
    @SuppressWarnings("unused")
    @JsonProperty("timestamp")
    public void setTimestampFromNanoseconds(long timestampNs) {
        this.timestamp = timestampNs / 1_000_000L;
    }

    @NotNull
    protected String source; // string
    @NotNull
    protected String nodeId; // custom tag extracted from the source field via processors (see gnmic.yml)
    @Nullable
    protected String[] deletes; // string

    @Override
    public EventType getEventType() {
        return EventType.GNMI;
    }

    @SuppressWarnings("unused")
    @JsonProperty("tags")
    protected void unpackTags(Map<String, Object> tags) {
        if (tags == null) {
            return;
        }
        // Extract common source fields
        this.source = (String) tags.get("source");
        this.nodeId = (String) tags.get("node-id");
        // Call method for subclass-specific tags
        unpackSpecificTags(tags);
    }

    // Subclasses implement their specific tag extraction
    protected abstract void unpackSpecificTags(Map<String, Object> tags);

    protected abstract void unpackValues(Map<String, Object> values);
}
