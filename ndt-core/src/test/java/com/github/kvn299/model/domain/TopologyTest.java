package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.topology.InterfaceOperStateEvent;
import com.github.kvn299.model.events.input.topology.OperState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;


class TopologyTest {

    private Topology topology;

    @BeforeEach
    void setUp() {
        topology = new Topology();
    }

    @Test
    void shouldCreateRouterInfo_whenApplyingEventForNewNode() {
        InterfaceOperStateEvent event = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.UP, 1000L);

        topology.apply(event);

        assertEquals(1, topology.getRouterInfoMap().size());
        RouterInfo routerInfo = topology.getRouterInfoMap().get("router1");
        assertEquals(event.getNodeId(), routerInfo.getNodeId());
    }

    @Test
    void shouldReuseRouterInfo_whenApplyingMultipleEventsForSameNode() {
        InterfaceOperStateEvent event1 = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.UP, 1000L);
        InterfaceOperStateEvent event2 = createInterfaceOperStateEvent("router1", "ethernet-1/2", OperState.DOWN, 2000L);

        topology.apply(event1);
        topology.apply(event2);

        // Should still only have one RouterInfo
        assertEquals(1, topology.getRouterInfoMap().size());
        // Verify the RouterInfo has both interfaces (proving it was reused)
        RouterInfo routerInfo = topology.getRouterInfoMap().get("router1");
        assertEquals(2, routerInfo.getInterfaceInfoMap().size());
    }

    @Test
    void shouldCreateMultipleRouters_whenApplyingEventsForDifferentNodes() {
        InterfaceOperStateEvent event1 = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.UP, 1000L);
        InterfaceOperStateEvent event2 = createInterfaceOperStateEvent("router2", "ethernet-1/1", OperState.DOWN, 2000L);

        topology.apply(event1);
        topology.apply(event2);

        assertEquals(2, topology.getRouterInfoMap().size());
        assertNotNull(topology.getRouterInfoMap().get("router1"));
        assertNotNull(topology.getRouterInfoMap().get("router2"));
    }

    private InterfaceOperStateEvent createInterfaceOperStateEvent(
            String nodeId, String interfaceName, OperState operState, long timestamp) {
        InterfaceOperStateEvent event = new InterfaceOperStateEvent();
        event.setNodeId(nodeId);
        event.setSource(nodeId + ":12345");
        event.setName("interface_oper_state");
        event.setTimestamp(timestamp);
        event.setInterfaceName(interfaceName);
        event.setOperState(operState);
        return event;
    }
}
