package com.github.kvn299.model.events.input.topology;

import com.github.kvn299.model.common.enums.OperState;
import com.github.kvn299.model.events.input.GnmiEvent;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import org.apache.commons.collections.MapUtils;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.JsonProperty;
import org.jetbrains.annotations.NotNull;

import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
public class SubinterfaceOperStateEvent extends GnmiEvent implements TopologyEvent {
    // Tags, should never be null
    @NotNull
    private String interfaceName; // string
    private int subinterfaceIndex; // uint32 (should be Long to cover full range, but int is enough in practice)

    // Values, may be null
    private OperState operState; // is never null because as of right now the subscription is only on this leaf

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
        this.operState = OperState.fromValue((String) values.get("oper-state"));
    }
}
