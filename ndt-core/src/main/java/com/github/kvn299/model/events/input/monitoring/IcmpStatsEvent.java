package com.github.kvn299.model.events.input.monitoring;

import com.github.kvn299.model.common.enums.IcmpType;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.util.DeserializationUtil;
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
public class IcmpStatsEvent extends GnmiEvent {
    // Tags, should never be null
    @NotNull
    private String networkInstanceName; // string
    @NotNull
    private IcmpType type; // enumeration

    // Values, may be null
    @Nullable
    private Long inPackets; // counter64
    @Nullable
    private Long outPackets; // counter64
    @Nullable
    private Long outErrorPackets; // counter64

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.networkInstanceName = (String) tags.get("network-instance_name");
        this.type = IcmpType.fromValue((String) tags.get("type_name"));
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.inPackets = DeserializationUtil.getLongValue(values, "in-packets");
        this.outPackets = DeserializationUtil.getLongValue(values, "out-packets");
        this.outErrorPackets = DeserializationUtil.getLongValue(values, "out-error-packets");
    }
}
