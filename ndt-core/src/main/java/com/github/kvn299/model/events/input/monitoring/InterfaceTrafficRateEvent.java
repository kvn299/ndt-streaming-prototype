package com.github.kvn299.model.events.input.monitoring;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.InterfaceEvent;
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
public class InterfaceTrafficRateEvent extends GnmiEvent implements InterfaceEvent {
    // Tags, should never be null
    @NotNull
    private String interfaceName;

    // Values, may be null
    // Note: gNMI uses uint64 for these counters, but Java has no unsigned 64-bit type,
    // is safe in practice in this case.
    @Nullable
    private Long inBps; // uint64: Ingress bandwidth utilization of the port in bits per second
    @Nullable
    private Long outBps; // uint64: Egress bandwidth utilization of the port in bits per second

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.interfaceName = (String) tags.get("interface_name");
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.inBps = DeserializationUtil.getLongValue(values, "in-bps");
        this.outBps = DeserializationUtil.getLongValue(values, "out-bps");
    }
}
