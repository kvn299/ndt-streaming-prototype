package com.github.kvn299.model.events.input.monitoring;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.SubinterfaceEvent;
import com.github.kvn299.util.DeserializationUtil;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.commons.collections.MapUtils;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.jetbrains.annotations.NotNull;
import org.jetbrains.annotations.Nullable;

import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
public class SubinterfaceStatsEvent extends GnmiEvent implements SubinterfaceEvent {
    // Tags, should never be null
    @NotNull
    private String interfaceName;
    private int subinterfaceIndex; // uint32 (should be Long to cover full range, but int is enough in practice)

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
    @Nullable
    private Long inForwardedPackets; // counter64
    @Nullable
    private Long outForwardedPackets; // counter64
    @Nullable
    private Long inForwardedOctets; // counter64
    @Nullable
    private Long outForwardedOctets; // counter64

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.interfaceName = (String) tags.get("interface_name");
        this.subinterfaceIndex = MapUtils.getIntValue(tags, "subinterface_index"); // use MapUtils because we map to int and not Integer
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.inOctets = DeserializationUtil.getLongValue(values, "in-octets");
        this.outOctets = DeserializationUtil.getLongValue(values, "out-octets");
        this.inPackets = DeserializationUtil.getLongValue(values, "in-packets");
        this.outPackets = DeserializationUtil.getLongValue(values, "out-packets");
        this.inDiscardedPackets = DeserializationUtil.getLongValue(values, "in-discarded-packets");
        this.outDiscardedPackets = DeserializationUtil.getLongValue(values, "out-discarded-packets");
        this.inErrorPackets = DeserializationUtil.getLongValue(values, "in-error-packets");
        this.outErrorPackets = DeserializationUtil.getLongValue(values, "out-error-packets");
        this.inForwardedPackets = DeserializationUtil.getLongValue(values, "in-forwarded-packets");
        this.outForwardedPackets = DeserializationUtil.getLongValue(values, "out-forwarded-packets");
        this.inForwardedOctets = DeserializationUtil.getLongValue(values, "in-forwarded-octets");
        this.outForwardedOctets = DeserializationUtil.getLongValue(values, "out-forwarded-octets");
    }
}
