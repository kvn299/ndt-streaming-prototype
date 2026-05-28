package com.github.kvn299.model.events.input.config;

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
     /*
     * Note on list synchronization and DELETE events for next-hop-groups:
     *
     * This event represents a granular update for a next-hop-group (NHG).
     * Reconstructing the complete state of a NHG's next-hop list poses some issues with ON_CHANGE subscriptions
     * on SR Linux due to the following observed behaviors:
     *
     * 1. No explicit deletes for individual members: When a single next-hop (NH) is removed from a group
     *    (e.g., by disabling an interface), the gNMI server does NOT send a delete notification for that specific NH path.
     *    Instead, it only sends update notifications for the remaining members representing the "new state". The only delete
     *    that is received is for the entire NHG if the group itself is removed or all NHs of that group are deleted/removed (not just disabled).
     *
     * 2. Updates may be scattered across gNMI notifications/SubscriptionResponses:
     *    The update notifications for the members of a single NHG can be scattered across multiple, independent
     *    gNMI notification messages, each with its own timestamp.
     *
     * The issue:
     * Since there are no deletes, it should be assumed that every update is a full replacement
     * (updating the list with each event would miss deletions). This is not safe, because scattered updates are possible.
     * The application (this Flink job) can't distinguish between an incremental ADD operation and a full REPLACE of the NHs of the group.
     *
     * Possible workaround:
     * It's possible to use an update-based technique (which would miss deletions) in addition to a periodic full re-sync
     * by using a secondary sample-based subscription. But this of course would still not fix temporary inconsistencies.
     *
     * Final note:
     * I asked on the discord of SR Linux for assistance since this behavior might also just be a bug.
     */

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
