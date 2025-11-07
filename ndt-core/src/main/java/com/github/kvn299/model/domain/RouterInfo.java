package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.topology.TopologyEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class RouterInfo implements Serializable {
    private String nodeId;
    // Map: interfaceName -> InterfaceInfo
    private Map<String, InterfaceInfo> interfaceInfoMap = new HashMap<>();

    // Used to initialize fields that get a fixed value (YANG keys from gNMI) and are part of any topology related event
    // Workaround because final can't be used since NoArgsConstructor is necessary for flink's serde
    public void setInitialImmutableValues(GnmiEvent event) {
        if (nodeId != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        nodeId = event.getNodeId();
    }

    // Idea: Each object knows how to update itself -> chain of updates; code is more spread out and easier to read and write than in a centralized method.
    // Set information on each respective level and pass the event to the deeper layers of the object -> each object layer checks/updates it's respective information
    // Each method first updates information on its own level and then checks if it has to create a new object for the lower level or if it already exists and might just need to be updated.
    // The method does not know if the update contains any more updates necessary for the lower levels - this is the job of each level respectively. It only cares about its own information.
    // Used to apply values from events to variable fields.
    public void apply(GnmiEvent event) {
        // Cast to TopologyEvent to be able to use getInterfaceName()
        if (!(event instanceof TopologyEvent topologyEvent)) {
            throw new IllegalArgumentException("Expected TopologyEvent, got: " + event.getClass());
        }
        String interfaceName = topologyEvent.getInterfaceName();
        InterfaceInfo interfaceInfo = interfaceInfoMap.get(interfaceName);
        if (interfaceInfo == null) {
            interfaceInfo = new InterfaceInfo();
            interfaceInfo.setInitialImmutableValues(topologyEvent);
            interfaceInfoMap.put(interfaceName, interfaceInfo);
        }
        interfaceInfo.apply(event);
    }
}
