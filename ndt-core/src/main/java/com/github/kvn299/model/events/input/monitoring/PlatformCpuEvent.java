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
public class PlatformCpuEvent extends GnmiEvent implements PlatformEvent {
    // Tags, should never be null
    @NotNull
    private String controlSlot; // string
    @NotNull
    private String cpuIndex; // union(uint64, enumeration (contains all))

    // Values, may be null
    @Nullable
    private Integer instant; // uint8 with range 0..100
    @Nullable
    private Integer averagePerMinute; // uint8 with range 0..100
    @Nullable
    private Integer average5Minutes; // uint8 with range 0..100
    @Nullable
    private Integer average15Minutes; // uint8 with range 0..100

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.controlSlot = (String) tags.get("control_slot");
        this.cpuIndex = (String) tags.get("cpu_index");
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.instant = DeserializationUtil.getIntegerValue(values, "instant");
        this.averagePerMinute = DeserializationUtil.getIntegerValue(values, "average-1");
        this.average5Minutes = DeserializationUtil.getIntegerValue(values, "average-5");
        this.average15Minutes = DeserializationUtil.getIntegerValue(values, "average-15");
    }
}
