package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.topology.InterfaceOperStateEvent;
import com.github.kvn299.model.events.input.topology.LldpNeighborsEvent;
import com.github.kvn299.model.events.input.topology.OperState;
import com.github.kvn299.model.events.input.topology.SubinterfaceOperStateEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class InterfaceInfoTest {

    private InterfaceInfo interfaceInfo;

    @BeforeEach
    void setUp() {
        interfaceInfo = new InterfaceInfo();
    }

    // setInitialImmutableValues() tests

    @Test
    void shouldSetInterfaceName_whenCalledFirstTime() {
        InterfaceOperStateEvent event = createInterfaceOperStateEvent("ethernet-1/1", OperState.UP, 1000L);

        interfaceInfo.setInitialImmutableValues(event);

        assertEquals(event.getInterfaceName(), interfaceInfo.getInterfaceName());
    }

    @Test
    void shouldThrowException_whenCalledTwice() {
        InterfaceOperStateEvent event1 = createInterfaceOperStateEvent("ethernet-1/1", OperState.UP, 1000L);
        InterfaceOperStateEvent event2 = createInterfaceOperStateEvent("ethernet-1/1", OperState.DOWN, 2000L);

        interfaceInfo.setInitialImmutableValues(event1);

        assertThrows(IllegalStateException.class, () -> interfaceInfo.setInitialImmutableValues(event2));
    }

    // apply() with InterfaceOperStateEvent tests

    @Test
    void shouldSetOperState_whenApplyingInterfaceOperStateEvent() {
        InterfaceOperStateEvent event = createInterfaceOperStateEvent("ethernet-1/1", OperState.UP, 1000L);

        interfaceInfo.apply(event);

        assertEquals(event.getOperState(), interfaceInfo.getOperState().getValue());
        assertEquals(event.getTimestamp(), interfaceInfo.getOperState().getTimestampNs());
    }

    @Test
    void shouldUpdateOperState_whenApplyingNewerEvent() {
        InterfaceOperStateEvent event1 = createInterfaceOperStateEvent("ethernet-1/1", OperState.UP, 1000L);
        InterfaceOperStateEvent event2 = createInterfaceOperStateEvent("ethernet-1/1", OperState.DOWN, 2000L);

        interfaceInfo.apply(event1);
        interfaceInfo.apply(event2);

        assertEquals(event2.getOperState(), interfaceInfo.getOperState().getValue());
        assertEquals(event2.getTimestamp(), interfaceInfo.getOperState().getTimestampNs());
    }

    @Test
    void shouldNotUpdateOperState_whenApplyingOlderEvent() {
        InterfaceOperStateEvent event1 = createInterfaceOperStateEvent("ethernet-1/1", OperState.UP, 2000L);
        InterfaceOperStateEvent event2 = createInterfaceOperStateEvent("ethernet-1/1", OperState.DOWN, 1000L);

        interfaceInfo.apply(event1);
        interfaceInfo.apply(event2);

        assertEquals(event1.getOperState(), interfaceInfo.getOperState().getValue());
        assertEquals(event1.getTimestamp(), interfaceInfo.getOperState().getTimestampNs());
    }

    @Test
    void shouldNotApplyEvent_whenOperStateIsNull() {
        InterfaceOperStateEvent event = createInterfaceOperStateEvent("ethernet-1/1", null, 1000L);

        interfaceInfo.apply(event);

        assertNull(interfaceInfo.getOperState());
    }

    // apply() with SubinterfaceOperStateEvent tests

    @Test
    void shouldCreateSubinterfaceInfo_whenApplyingEventForNewSubinterface() {
        SubinterfaceOperStateEvent event = createSubinterfaceOperStateEvent("ethernet-1/1", 7, OperState.UP, 1500L);

        interfaceInfo.apply(event);

        assertEquals(1, interfaceInfo.getSubinterfaceInfoMap().size());
        SubinterfaceInfo subinterfaceInfo = interfaceInfo.getSubinterfaceInfoMap().get(7);
        assertEquals(event.getSubinterfaceIndex(), subinterfaceInfo.getSubinterfaceIndex());
    }

    @Test
    void shouldReuseSubinterfaceInfo_whenApplyingMultipleEventsForSameSubinterface() {
        SubinterfaceOperStateEvent event1 = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.UP, 1500L);
        SubinterfaceOperStateEvent event2 = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.DOWN, 2000L);

        interfaceInfo.apply(event1);
        interfaceInfo.apply(event2);

        assertEquals(1, interfaceInfo.getSubinterfaceInfoMap().size());
        SubinterfaceInfo subinterfaceInfo = interfaceInfo.getSubinterfaceInfoMap().get(0);
        assertEquals(event2.getOperState(), subinterfaceInfo.getOperState().getValue());
    }

    @Test
    void shouldCreateMultipleSubinterfaces_whenApplyingEventsForDifferentIndices() {
        SubinterfaceOperStateEvent event1 = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.UP, 1500L);
        SubinterfaceOperStateEvent event2 = createSubinterfaceOperStateEvent("ethernet-1/1", 1, OperState.DOWN, 2000L);

        interfaceInfo.apply(event1);
        interfaceInfo.apply(event2);

        assertEquals(2, interfaceInfo.getSubinterfaceInfoMap().size());
        assertNotNull(interfaceInfo.getSubinterfaceInfoMap().get(0));
        assertNotNull(interfaceInfo.getSubinterfaceInfoMap().get(1));
    }

    // apply() with LldpNeighborsEvent tests

    @Test
    void shouldCreateNeighborInfo_whenApplyingLldpEventForNewNeighbor() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", "router2", 2000L);

        interfaceInfo.apply(event);

        assertEquals(1, interfaceInfo.getNeighborInfoMap().size());
        NeighborInfo neighborInfo = interfaceInfo.getNeighborInfoMap().get("neighbor1");
        assertEquals(event.getNeighborId(), neighborInfo.getNeighborId());
    }

    @Test
    void shouldReuseNeighborInfo_whenApplyingMultipleEventsForSameNeighbor() {
        LldpNeighborsEvent event1 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null, 2000L);
        LldpNeighborsEvent event2 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", "router2", 3000L);

        interfaceInfo.apply(event1);
        interfaceInfo.apply(event2);

        assertEquals(1, interfaceInfo.getNeighborInfoMap().size());
        NeighborInfo neighborInfo = interfaceInfo.getNeighborInfoMap().get("neighbor1");
        assertEquals(event2.getSystemName(), neighborInfo.getSystemName());
    }

    @Test
    void shouldCreateMultipleNeighbors_whenApplyingEventsForDifferentNeighborIds() {
        LldpNeighborsEvent event1 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", "router2", 2000L);
        LldpNeighborsEvent event2 = createLldpNeighborsEvent("ethernet-1/1", "neighbor2", "router3", 3000L);

        interfaceInfo.apply(event1);
        interfaceInfo.apply(event2);

        assertEquals(2, interfaceInfo.getNeighborInfoMap().size());
        assertNotNull(interfaceInfo.getNeighborInfoMap().get("neighbor1"));
        assertNotNull(interfaceInfo.getNeighborInfoMap().get("neighbor2"));
    }


    private InterfaceOperStateEvent createInterfaceOperStateEvent(String interfaceName, OperState operState, long timestamp) {
        InterfaceOperStateEvent event = new InterfaceOperStateEvent();
        event.setInterfaceName(interfaceName);
        event.setOperState(operState);
        event.setTimestamp(timestamp);
        event.setNodeId("srl1");
        event.setSource("srl1:1337");
        event.setName("interface_oper_state");
        return event;
    }

    private SubinterfaceOperStateEvent createSubinterfaceOperStateEvent(String interfaceName, int subinterfaceIndex, OperState operState, long timestamp) {
        SubinterfaceOperStateEvent event = new SubinterfaceOperStateEvent();
        event.setInterfaceName(interfaceName);
        event.setSubinterfaceIndex(subinterfaceIndex);
        event.setOperState(operState);
        event.setTimestamp(timestamp);
        event.setNodeId("srl1");
        event.setSource("srl1:1337");
        event.setName("subinterface_oper_state");
        return event;
    }

    private LldpNeighborsEvent createLldpNeighborsEvent(String interfaceName, String neighborId, String systemName, long timestamp) {
        LldpNeighborsEvent event = new LldpNeighborsEvent();
        event.setInterfaceName(interfaceName);
        event.setNeighborId(neighborId);
        event.setSystemName(systemName);
        event.setTimestamp(timestamp);
        event.setNodeId("srl1");
        event.setSource("srl1:1337");
        event.setName("lldp_neighbors");
        return event;
    }
}
