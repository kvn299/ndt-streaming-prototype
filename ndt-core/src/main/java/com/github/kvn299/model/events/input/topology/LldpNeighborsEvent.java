package com.github.kvn299.model.events.input.topology;

import com.github.kvn299.model.events.input.GnmiEvent;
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
public class LldpNeighborsEvent extends GnmiEvent {
    // Tags, should never be null
    @NotNull
    private String neighborId; // string: System generated identifier for the remote neighbor; should be same as chassis-id in practice
    @NotNull
    private String interfaceName; // leafref/base-interface-ref -> string (/interface[name=*]/name)
    @NotNull
    private LldpSystemCapability capabilityName; // identityref (base: LLDP_SYSTEM_CAPABILITY)

    // Values, may be null
    @Nullable
    private String systemName; // string: system's fully qualified domain name
    @Nullable
    private String portId; // union(string, binary) ("string-or-binary")
    @Nullable
    private String chassisId; // chassis ID of the remote neighbor; should be same as neighbor-id in practice
    @Nullable
    private PortIdType portIdType; // typedef/enumeration ("port-id-type")
    @Nullable
    private ChassisIdType chassisIdType; // typedef/enumeration ("chassis-id-type")

    @Override
    protected void unpackSpecificTags(Map<String, Object> tags) {
        this.neighborId = (String) tags.get("neighbor_id");
        this.interfaceName = (String) tags.get("interface_name");
        this.capabilityName = LldpSystemCapability.fromValue((String) tags.get("capability_name"));
    }

    @Override
    @JsonProperty("values")
    protected void unpackValues(Map<String, Object> values) {
        if (values == null) {
            return;
        }
        this.systemName = (String) values.get("system-name");
        this.portId = (String) values.get("port-id");
        this.chassisId = (String) values.get("chassis-id");
        this.portIdType = PortIdType.fromValue((String) values.get("port-id-type"));
        this.chassisIdType = ChassisIdType.fromValue((String) values.get("chassis-id-type"));
    }
}
