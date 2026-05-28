package com.github.kvn299.model.events.input.config;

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
public class InterfaceIfIndexEvent extends GnmiEvent implements InterfaceEvent {
    // Tags, should never be null
    @NotNull
    private String interfaceName; // string

    // Values, may be null
    @Nullable
    private Long ifIndex; // uint32 (modeled as Long to handle unsigned range safely)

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
        this.ifIndex = DeserializationUtil.getLongValue(values, "ifindex");
    }
}
