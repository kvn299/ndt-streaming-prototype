package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.topology.OperState;
import com.github.kvn299.model.events.input.topology.SubinterfaceOperStateEvent;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class SubinterfaceInfoTest {

    private SubinterfaceInfo subinterfaceInfo;

    @BeforeEach
    void setUp() {
        subinterfaceInfo = new SubinterfaceInfo();
    }

    // setInitialImmutableValues() tests

    @Test
    void shouldSetInterfaceNameAndIndex_whenCalledFirstTime() {
        SubinterfaceOperStateEvent event = createSubinterfaceOperStateEvent("ethernet-1/1", 1, OperState.UP, 1000L);

        subinterfaceInfo.setInitialImmutableValues(event);

        assertEquals(event.getInterfaceName(), subinterfaceInfo.getInterfaceName());
        assertEquals(event.getSubinterfaceIndex(), subinterfaceInfo.getSubinterfaceIndex());
    }

    @Test
    void shouldThrowException_whenCalledTwice() {
        SubinterfaceOperStateEvent event1 = createSubinterfaceOperStateEvent("ethernet-1/1", 1, OperState.UP, 1000L);
        SubinterfaceOperStateEvent event2 = createSubinterfaceOperStateEvent("ethernet-1/1", 1, OperState.DOWN, 2000L);

        subinterfaceInfo.setInitialImmutableValues(event1);

        assertThrows(IllegalStateException.class, () -> subinterfaceInfo.setInitialImmutableValues(event2));
    }

    // apply() tests

    @Test
    void shouldSetOperState_whenApplyingEvent() {
        SubinterfaceOperStateEvent event = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.UP, 1000L);

        subinterfaceInfo.apply(event);

        assertEquals(event.getOperState(), subinterfaceInfo.getOperState().getValue());
        assertEquals(event.getTimestamp(), subinterfaceInfo.getOperState().getTimestampNs());
    }

    @Test
    void shouldUpdateOperState_whenApplyingNewerEvent() {
        SubinterfaceOperStateEvent event1 = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.UP, 1000L);
        SubinterfaceOperStateEvent event2 = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.DOWN, 2000L);

        subinterfaceInfo.apply(event1);
        subinterfaceInfo.apply(event2);

        assertEquals(event2.getOperState(), subinterfaceInfo.getOperState().getValue());
        assertEquals(event2.getTimestamp(), subinterfaceInfo.getOperState().getTimestampNs());
    }

    @Test
    void shouldNotUpdateOperState_whenApplyingOlderEvent() {
        SubinterfaceOperStateEvent event1 = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.UP, 2000L);
        SubinterfaceOperStateEvent event2 = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.DOWN, 1000L);

        subinterfaceInfo.apply(event1);
        subinterfaceInfo.apply(event2);

        assertEquals(event1.getOperState(), subinterfaceInfo.getOperState().getValue());
        assertEquals(event1.getTimestamp(), subinterfaceInfo.getOperState().getTimestampNs());
    }

    @Test
    void shouldNotApplyEvent_whenOperStateIsNull() {
        SubinterfaceOperStateEvent event = createSubinterfaceOperStateEvent("ethernet-1/1", 0, null, 1000L);

        subinterfaceInfo.apply(event);

        assertNull(subinterfaceInfo.getOperState());
    }

    @Test
    void shouldHandleOperStateTransitions() {
        SubinterfaceOperStateEvent upEvent = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.UP, 1000L);
        SubinterfaceOperStateEvent downEvent = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.DOWN, 2000L);
        SubinterfaceOperStateEvent upAgainEvent = createSubinterfaceOperStateEvent("ethernet-1/1", 0, OperState.UP, 3000L);

        subinterfaceInfo.apply(upEvent);
        assertEquals(upEvent.getOperState(), subinterfaceInfo.getOperState().getValue());
        assertEquals(upEvent.getTimestamp(), subinterfaceInfo.getOperState().getTimestampNs());

        subinterfaceInfo.apply(downEvent);
        assertEquals(downEvent.getOperState(), subinterfaceInfo.getOperState().getValue());
        assertEquals(downEvent.getTimestamp(), subinterfaceInfo.getOperState().getTimestampNs());

        subinterfaceInfo.apply(upAgainEvent);
        assertEquals(upAgainEvent.getOperState(), subinterfaceInfo.getOperState().getValue());
        assertEquals(upAgainEvent.getTimestamp(), subinterfaceInfo.getOperState().getTimestampNs());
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
}
