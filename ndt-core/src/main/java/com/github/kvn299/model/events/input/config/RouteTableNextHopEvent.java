package com.github.kvn299.model.events.input.config;

import com.github.kvn299.model.common.enums.FibNexthopType;
import com.github.kvn299.model.events.input.GnmiEvent;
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
public class RouteTableNextHopEvent extends GnmiEvent {
    /*
     * Note about DELETE:
     * NHs get deleted when the hop is unavailable, e.g. when the corresponding interface gets disabled,
     * when you disable the admin-state of the NH in the NHG or delete something such that the NH is not necessary anymore.
     */

    // Tags, should never be null
    @NotNull
    private String networkInstanceName;
    private long nextHopIndex;

    // Values, may be null
    @Nullable
    private FibNexthopType type; // identityref
    @Nullable
    private String subinterface; // leafref -> string: final output interface for NH; only not null when type is direct (/network-instance[name=*]/route-table/next-hop-group[index=*]/index)
    @Nullable
    private Long nextHopGroup; // leafref -> uint64: NHG used by route that resolves this NH (/network-instance[name=*]/route-table/next-hop-group[index=*]/index)
    @Nullable
    private Boolean resolved; // boolean: Indicates whether the next-hop is reachable and has been resolved
    @Nullable
    private Boolean resourceAllocationFailed; // boolean: true when an available resource was not available for this next-hop; path not usable

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.networkInstanceName = (String) tags.get("network-instance_name");
        this.nextHopIndex = MapUtils.getLongValue(tags, "next-hop_index"); // use MapUtils because we map to long and not Long
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.type = FibNexthopType.fromValue((String) values.get("type"));
        this.subinterface = (String) values.get("subinterface");
        this.nextHopGroup = DeserializationUtil.getLongValue(values, "next-hop-group");
        this.resolved = DeserializationUtil.getBooleanValue(values, "resolved");
        this.resourceAllocationFailed = DeserializationUtil.getBooleanValue(values, "resource-allocation-failed");
    }
}
