package com.github.kvn299.model.events.input.config;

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
public class AftIpv4EntryEvent extends GnmiEvent {
    /*
     * Note about DELETE:
     * If NHG is disabled/deleted -> delete notification; new one will be created when enabled
     * If all interfaces of NHG are disabled -> delete notification; same NHG will be used
     * If some interfaces of NHG are disabled -> sends update, but it just contains the already existing ID of NHG with no further info
     */

    // Tags, should never be null
    @NotNull
    private String networkInstanceName; // string
    @NotNull
    private String ipv4EntryPrefix; // typedef/string ("ipv4-prefix")

    // Values, may be null
    @Nullable
    private Long nextHopGroup; // leafref -> uint64 (/network-instance[name=*]/route-table/next-hop-group[index=*]/index)
                               // Reference to next-hop-group ID; requires joining with AftNextHopGroupEvent during processing
    @Nullable
    private String nextHopGroupNetworkInstance; // leafref -> string (/network-instance[name=*]/name)
                                                // Reference to network-instance name for the next-hop-group
    @Nullable
    private String originProtocol; // identityref (base: ip-route-type, e.g. "static", "bgp", "ospfv2", "ospfv3" "local"), could use enum but a bit overkill and since it's an identityref (extensible), String is safer and more flexible

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.networkInstanceName = (String) tags.get("network-instance_name");
        this.ipv4EntryPrefix = (String) tags.get("ipv4-entry_prefix");
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.nextHopGroup = DeserializationUtil.getLongValue(values, "next-hop-group");
        this.nextHopGroupNetworkInstance = (String) values.get("next-hop-group-network-instance");
        this.originProtocol = (String) values.get("origin-protocol");
    }
}
