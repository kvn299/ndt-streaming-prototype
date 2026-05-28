package com.github.kvn299.model.events.input.config;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.SubinterfaceEvent;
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
public class InterfaceIpv4AddressEvent extends GnmiEvent implements SubinterfaceEvent {
    // Tags, should never be null
    @NotNull
    private String interfaceName; // string
    private int subinterfaceIndex; // uint32 (should be Long to cover full range, but int is enough in practice)
    @NotNull
    private String addressIpPrefix; // typedef/string ("ipv4-prefix-with-host-bits")

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.interfaceName = (String) tags.get("interface_name");
        this.subinterfaceIndex = MapUtils.getIntValue(tags, "subinterface_index"); // use MapUtils because we map to int and not Integer
        this.addressIpPrefix = (String) tags.get("address_ip-prefix");
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        // No values to unpack for this subscription
        // Only the address prefix inside the tags is relevant as of right now
    }
}
