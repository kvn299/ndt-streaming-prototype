package com.github.kvn299.model.domain;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.common.enums.OperState;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.topology.InterfaceOperStateEvent;
import com.github.kvn299.model.events.input.topology.LldpNeighborsEvent;
import com.github.kvn299.model.events.input.topology.SubinterfaceOperStateEvent;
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
public class InterfaceInfo implements Serializable {
    private String interfaceName;
    private Timestamped<OperState> operState;
    // Map: subinterfaceIndex -> SubinterfaceInfo
    private Map<Integer, SubinterfaceInfo> subinterfaceInfoMap = new HashMap<>();
    // Map is necessary because one interface may have multiple neighbors (e.g., due to a switch)
    // Map: neighborId -> NeighborInfo
    private Map<String, NeighborInfo> neighborInfoMap = new HashMap<>();

    public void setInitialImmutableValues(TopologyEvent event) {
        if (interfaceName != null) {
            throw new IllegalStateException("Fixed values already set. This method may not be called again.");
        }
        interfaceName = event.getInterfaceName();
    }

    public void apply(GnmiEvent gnmiEvent) {
        if (gnmiEvent instanceof InterfaceOperStateEvent event) {
            insertInterfaceOperStateEvent(event);
        } else if (gnmiEvent instanceof SubinterfaceOperStateEvent event) {
            insertSubinterfaceOperStateEvent(event);
        } else if (gnmiEvent instanceof LldpNeighborsEvent event) {
            insertLldpNeighborsEvent(event);
        } else {
            throw new RuntimeException("Unexpected GnmiEvent type: " + gnmiEvent.getClass());
        }
    }

    private void insertInterfaceOperStateEvent(InterfaceOperStateEvent event) {
        OperState newOperState = event.getOperState();
        if (newOperState == null) {
            return;
        }
        if (operState == null) {
            operState = new Timestamped<>(newOperState, event.getTimestamp());
        } else {
            operState.updateIfOutdated(newOperState, event.getTimestamp());
        }
        // no further updates and calls along the "chain" because InterfaceOperStateEvent doesn't include any other updates
    }

    private void insertSubinterfaceOperStateEvent(SubinterfaceOperStateEvent event) {
        SubinterfaceInfo subinterfaceInfo = subinterfaceInfoMap.get(event.getSubinterfaceIndex());
        if (subinterfaceInfo == null) {
            subinterfaceInfo = new SubinterfaceInfo();
            subinterfaceInfo.setInitialImmutableValues(event);
            subinterfaceInfoMap.put(event.getSubinterfaceIndex(), subinterfaceInfo);
        }
        subinterfaceInfo.apply(event);
    }

    private void insertLldpNeighborsEvent(LldpNeighborsEvent event) {
        String neighborId = event.getNeighborId();
        NeighborInfo neighborInfo = neighborInfoMap.get(neighborId);
        if (neighborInfo == null) {
            neighborInfo = new NeighborInfo();
            neighborInfo.setInitialImmutableValues(event);
            neighborInfoMap.put(neighborId, neighborInfo);
        }
        neighborInfo.apply(event);
    }

}
