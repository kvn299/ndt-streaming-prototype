package com.github.kvn299.model.events.input.telemetry;

import com.github.kvn299.model.events.input.GnmiEvent;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
public class SubinterfaceStatsEvent extends GnmiEvent {
    // Tags, should never be null
    @NotNull
    private String interfaceName;
    private int subinterfaceIndex;

    // Values, may be null
    @Nullable
    private Long inOctets; // counter64
    @Nullable
    private Long outOctets; // counter64
    @Nullable
    private Long inPackets; // counter64
    @Nullable
    private Long outPackets; // counter64
    @Nullable
    private Long inDiscardedPackets; // counter64
    @Nullable
    private Long outDiscardedPackets; // counter64
    @Nullable
    private Long inErrorPackets; // counter64
    @Nullable
    private Long outErrorPackets; // counter64

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.interfaceName = (String) tags.get("interface_name");
        this.subinterfaceIndex = getIntegerValue(tags, "subinterface_index");
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.inOctets = getLongValue(values, "in-octets");
        this.outOctets = getLongValue(values, "out-octets");
        this.inPackets = getLongValue(values, "in-packets");
        this.outPackets = getLongValue(values, "out-packets");
        this.inDiscardedPackets = getLongValue(values, "in-discarded-packets");
        this.outDiscardedPackets = getLongValue(values, "out-discarded-packets");
        this.inErrorPackets = getLongValue(values, "in-error-packets");
        this.outErrorPackets = getLongValue(values, "out-error-packets");
    }
}
