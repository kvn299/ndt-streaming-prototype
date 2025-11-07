package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.events.input.topology.ChassisIdType;
import com.github.kvn299.model.events.input.topology.LldpNeighborsEvent;
import com.github.kvn299.model.events.input.topology.LldpSystemCapability;
import com.github.kvn299.model.events.input.topology.PortIdType;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class NeighborInfo implements Serializable {
    // Technically some of the fields might change over time which would make a timestamped datatype necessary.
    // In practice this shouldn't happen and should result in a new LLDP entry, so the timestamped<T> is omitted for most of the fields.
    private String neighborId; // Should be same as chassisId in practice but kept just to be sure
    private String interfaceName;
    private LldpSystemCapability capabilityName;
    private String systemName; // hostname/FQDN of neighbor; matches the remote's nodeId in this lab setup
    private String portId; // remote interface name
    private String chassisId;
    private PortIdType portIdType;
    private ChassisIdType chassisIdType;
    private Timestamped<Boolean> capabilityEnabled;

    public void setInitialImmutableValues(LldpNeighborsEvent event) {
        // capabilityName can be null initially while neighborId and interfaceName are always non-null.
        // This method may only be called until neighborId, interfaceName and capabilityName are set.
        // If neighborId or interfaceName are already set, the event must provide a capabilityName.
        if (neighborId != null && interfaceName != null && capabilityName != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        if ((neighborId != null || interfaceName != null) && event.getCapabilityName() == null) {
            throw new IllegalStateException("neighborId/interfaceName already set, and no capabilityName in event.");
        }
        neighborId = event.getNeighborId();
        interfaceName = event.getInterfaceName();
        if (capabilityName == null && event.getCapabilityName() != null) {
            capabilityName = event.getCapabilityName();
        }
    }

    public void apply(LldpNeighborsEvent event) {
        if (event.getSystemName() != null) {
            systemName = event.getSystemName();
        }
        if (event.getPortId() != null) {
            portId = event.getPortId();
        }
        if (event.getChassisId() != null) {
            chassisId = event.getChassisId();
        }
        if (event.getPortIdType() != null) {
            portIdType = event.getPortIdType();
        }
        if (event.getChassisIdType() != null) {
            chassisIdType = event.getChassisIdType();
        }
        if (event.getCapabilityEnabled() != null) {
            if (capabilityEnabled == null) {
                capabilityEnabled = new Timestamped<>(event.getCapabilityEnabled(), event.getTimestamp());
            } else {
                capabilityEnabled.updateIfOutdated(event.getCapabilityEnabled(), event.getTimestamp());
            }
        }
    }
}
