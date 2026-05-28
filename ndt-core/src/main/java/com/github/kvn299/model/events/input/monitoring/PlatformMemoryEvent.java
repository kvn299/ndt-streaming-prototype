package com.github.kvn299.model.events.input.monitoring;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.PlatformEvent;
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
public class PlatformMemoryEvent extends GnmiEvent implements PlatformEvent {
    // Tags, should never be null
    @NotNull
    private String controlSlot; // string

    // Values, may be null
    @Nullable
    private Long utilization; // uint64 (percentage)
    @Nullable
    private Long free; // uint64 (bytes)
    @Nullable
    private Long physical; // uint64 (bytes, total physical memory) 

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.controlSlot = (String) tags.get("control_slot");
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.utilization = DeserializationUtil.getLongValue(values, "utilization");
        this.free = DeserializationUtil.getLongValue(values, "free");
        this.physical = DeserializationUtil.getLongValue(values, "physical");
    }
}
