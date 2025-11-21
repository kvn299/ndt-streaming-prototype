package com.github.kvn299.model.events.input.topology;

import com.github.kvn299.model.common.enums.ChassisIdType;
import com.github.kvn299.model.common.enums.LldpSystemCapability;
import com.github.kvn299.model.common.enums.PortIdType;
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
public class LldpNeighborsEvent extends GnmiEvent implements TopologyEvent {
    /*
     * Note about DELETE:
     * When a LLDP neighbor is not connected to a router anymore, this router emits a "delete" in the gNMI notification.
     * This happens even if the neighbor initiated the disconnect (e.g., by disabling the interface, disconnecting the cable, or rebooting).
     * gNMI will send DELETE events with delete array that contain paths like (though deleting the capability is unnecessary since the parent is deleted):
     * - "/srl_nokia-system:system/srl_nokia-lldp:lldp/interface/neighbor/capability"
     * - "/srl_nokia-system:system/srl_nokia-lldp:lldp/interface/neighbor" (complete neighbor deletion)
     */

    // Tags, should never be null
    @NotNull
    private String neighborId; // string: System generated identifier for the remote neighbor; should be same as chassis-id in practice
    @NotNull
    private String interfaceName; // leafref/base-interface-ref -> string (/interface[name=*]/name)
    @Nullable
    private LldpSystemCapability capabilityName; // identityref (base: LLDP_SYSTEM_CAPABILITY)
                                                 // Nullable: Only present for capability updates
    // Values, may be null
    @Nullable
    private String systemName; // string: The administratively assigned name of the remote neighbor (in this prototype it matches the nodeId because clab sets the SRL hostname = container name)
    @Nullable
    private String portId; // union(string, binary) ("string-or-binary"); Port ID of the remote neighbor
    @Nullable
    private String chassisId; // chassis ID of the remote neighbor; should be same as neighbor-id in practice
    @Nullable
    private PortIdType portIdType; // typedef/enumeration ("port-id-type"); type of identifier used in the port-id field
    @Nullable
    private ChassisIdType chassisIdType; // typedef/enumeration ("chassis-id-type"); type of identifier used in the chassis-id field
    @Nullable
    private Boolean capabilityEnabled; // boolean; indicates if corresponding system capability is enabled on neighbor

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
        this.capabilityEnabled = DeserializationUtil.getBooleanValue(values, "enabled");
    }
}
