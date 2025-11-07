package com.github.kvn299.model.events.input.state;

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
public class RouteTableNextHopGroupEvent extends GnmiEvent {
    // Tags, should never be null (except nextHopId)
    @NotNull
    private String networkInstanceName; // string
    private long nextHopGroupIndex; // uint64: globally unique group ID (not consistent across reboots)
    @Nullable
    private Integer nextHopId; // uint16: locally unique identifier for this member within its parent Next-Hop Group (not global ID, more like an idx)
                               // Nullable: Only present for next-hop-level updates; absent for group-level data (e.g. backup-next-hop-group)

    // Values, may be null
    @Nullable
    private Boolean backupActive; // boolean
    @Nullable
    private Long backupNextHopGroup; // leafref -> uint64 (/network-instance[name=*]/route-table/next-hop-group[index=*]/index)

    @Nullable
    private Long nextHop; // leafref -> uint64 (/network-instance[name=*]/route-table/next-hop[index=*]/index)
                          // A system-wide unique identifier of a next-hop object (system allocated)
                          // Note: In the YANG model, next-hop is a list, but gNMI streams individual entries as separate events.
                          // Multiple events with the same nextHopGroupId but different nextHopIndex need to be
                          // aggregated/joined during processing to reconstruct the complete next-hop-group.

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.networkInstanceName = (String) tags.get("network-instance_name");
        this.nextHopGroupIndex = MapUtils.getLongValue(tags, "next-hop-group_index"); // use MapUtils because we map to long and not Long
        this.nextHopId = DeserializationUtil.getIntegerValue(tags, "next-hop_id");
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.backupActive = DeserializationUtil.getBooleanValue(values, "backup-active");
        this.backupNextHopGroup = DeserializationUtil.getLongValue(values, "backup-next-hop-group");
        this.nextHop =  DeserializationUtil.getLongValue(values, "next-hop");
    }
}
