package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.topology.InterfaceOperStateEvent;
import com.github.kvn299.model.events.input.topology.OperState;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class RouterInfoTest {

    private RouterInfo routerInfo;

    @BeforeEach
    void setUp() {
        routerInfo = new RouterInfo();
    }

    // setInitialImmutableValues() tests

    @Test
    void shouldSetNodeId_whenCalledFirstTime() {
        InterfaceOperStateEvent event = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.UP, 1000L);

        routerInfo.setInitialImmutableValues(event);

        assertEquals(event.getNodeId(), routerInfo.getNodeId());
    }

    @Test
    void shouldThrowException_whenCalledTwice() {
        InterfaceOperStateEvent event1 = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.UP, 1000L);
        InterfaceOperStateEvent event2 = createInterfaceOperStateEvent("router1", "ethernet-1/2", OperState.DOWN, 2000L);

        routerInfo.setInitialImmutableValues(event1);

        assertThrows(IllegalStateException.class, () -> routerInfo.setInitialImmutableValues(event2));
    }

    // apply() tests

    @Test
    void shouldCreateInterfaceInfo_whenApplyingEventForNewInterface() {
        InterfaceOperStateEvent event = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.UP, 1000L);

        routerInfo.apply(event);

        assertEquals(1, routerInfo.getInterfaceInfoMap().size());
        InterfaceInfo interfaceInfo = routerInfo.getInterfaceInfoMap().get("ethernet-1/1");
        assertEquals(event.getInterfaceName(), interfaceInfo.getInterfaceName());
    }

    @Test
    void shouldReuseInterfaceInfo_whenApplyingMultipleEventsForSameInterface() {
        InterfaceOperStateEvent event1 = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.UP, 1000L);
        InterfaceOperStateEvent event2 = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.DOWN, 2000L);

        routerInfo.apply(event1);
        routerInfo.apply(event2);

        // Should still only have one InterfaceInfo
        assertEquals(1, routerInfo.getInterfaceInfoMap().size());
        // Verify the state was updated (proving it's the same object being reused)
        InterfaceInfo interfaceInfo = routerInfo.getInterfaceInfoMap().get("ethernet-1/1");
        assertEquals(event2.getOperState(), interfaceInfo.getOperState().getValue());
    }

    @Test
    void shouldCreateMultipleInterfaces_whenApplyingEventsForDifferentInterfaces() {
        InterfaceOperStateEvent event1 = createInterfaceOperStateEvent("router1", "ethernet-1/1", OperState.UP, 1000L);
        InterfaceOperStateEvent event2 = createInterfaceOperStateEvent("router1", "ethernet-1/2", OperState.DOWN, 2000L);

        routerInfo.apply(event1);
        routerInfo.apply(event2);

        assertEquals(2, routerInfo.getInterfaceInfoMap().size());
        assertNotNull(routerInfo.getInterfaceInfoMap().get("ethernet-1/1"));
        assertNotNull(routerInfo.getInterfaceInfoMap().get("ethernet-1/2"));
    }

    @Test
    void shouldThrowException_whenApplyingNonTopologyEvent() {
        // Create a GnmiEvent that's not a TopologyEvent
        GnmiEvent nonTopologyEvent = new GnmiEvent() {
            @Override
            protected void unpackSpecificTags(java.util.Map<String, Object> tags) {
            }

            @Override
            protected void unpackValues(java.util.Map<String, Object> values) {
            }
        };

        assertThrows(IllegalArgumentException.class, () -> routerInfo.apply(nonTopologyEvent));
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
