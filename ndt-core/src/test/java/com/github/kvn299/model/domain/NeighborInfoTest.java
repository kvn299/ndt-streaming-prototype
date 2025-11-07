package com.github.kvn299.model.domain;

import com.github.kvn299.model.events.input.topology.ChassisIdType;
import com.github.kvn299.model.events.input.topology.LldpNeighborsEvent;
import com.github.kvn299.model.events.input.topology.LldpSystemCapability;
import com.github.kvn299.model.events.input.topology.PortIdType;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class NeighborInfoTest {

    private NeighborInfo neighborInfo;

    @BeforeEach
    void setUp() {
        neighborInfo = new NeighborInfo();
    }

    // setInitialImmutableValues() tests

    @Test
    void shouldSetNeighborIdAndInterfaceName_whenCalledFirstTime() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", LldpSystemCapability.ROUTER);

        neighborInfo.setInitialImmutableValues(event);

        assertEquals(event.getNeighborId(), neighborInfo.getNeighborId());
        assertEquals(event.getInterfaceName(), neighborInfo.getInterfaceName());
    }

    @Test
    void shouldSetCapabilityName_whenPresentInFirstEvent() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", LldpSystemCapability.ROUTER);

        neighborInfo.setInitialImmutableValues(event);

        assertEquals(event.getCapabilityName(), neighborInfo.getCapabilityName());
    }

    @Test
    void shouldAllowNullCapabilityName_inFirstEvent() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);

        neighborInfo.setInitialImmutableValues(event);

        assertNull(neighborInfo.getCapabilityName());
    }

    @Test
    void shouldSetCapabilityName_whenNullInitiallyButProvidedLater() {
        LldpNeighborsEvent event1 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        LldpNeighborsEvent event2 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", LldpSystemCapability.WLAN_ACCESS_POINT);

        neighborInfo.setInitialImmutableValues(event1);
        neighborInfo.setInitialImmutableValues(event2);

        assertEquals(event2.getCapabilityName(), neighborInfo.getCapabilityName());
    }

    @Test
    void shouldThrowException_whenCalledTwiceWithNonNullValues() {
        LldpNeighborsEvent event1 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", LldpSystemCapability.ROUTER);
        LldpNeighborsEvent event2 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", LldpSystemCapability.WLAN_ACCESS_POINT);

        neighborInfo.setInitialImmutableValues(event1);

        assertThrows(IllegalStateException.class, () -> neighborInfo.setInitialImmutableValues(event2));
    }

    // apply() tests

    @Test
    void shouldUpdateSystemName_whenProvided() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event.setSystemName("router2");

        neighborInfo.apply(event);

        assertEquals(event.getSystemName(), neighborInfo.getSystemName());
    }

    @Test
    void shouldUpdatePortId_whenProvided() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event.setPortId("ethernet-1/2");

        neighborInfo.apply(event);

        assertEquals(event.getPortId(), neighborInfo.getPortId());
    }

    @Test
    void shouldUpdateChassisId_whenProvided() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event.setChassisId("1A:7C:03:FF:00:00");

        neighborInfo.apply(event);

        assertEquals(event.getChassisId(), neighborInfo.getChassisId());
    }

    @Test
    void shouldUpdatePortIdType_whenProvided() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event.setPortIdType(PortIdType.INTERFACE_NAME);

        neighborInfo.apply(event);

        assertEquals(event.getPortIdType(), neighborInfo.getPortIdType());
    }

    @Test
    void shouldUpdateChassisIdType_whenProvided() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event.setChassisIdType(ChassisIdType.MAC_ADDRESS);

        neighborInfo.apply(event);

        assertEquals(event.getChassisIdType(), neighborInfo.getChassisIdType());
    }

    @Test
    void shouldUpdateCapabilityEnabled_whenProvidedAndApplyingNewerEvent() {
        LldpNeighborsEvent event1 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event1.setCapabilityEnabled(false);
        LldpNeighborsEvent event2 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event2.setCapabilityEnabled(true);
        event2.setTimestamp(2000L);

        neighborInfo.apply(event1);
        neighborInfo.apply(event2);

        assertEquals(event2.getCapabilityEnabled(), neighborInfo.getCapabilityEnabled().getValue());
        assertEquals(event2.getTimestamp(), neighborInfo.getCapabilityEnabled().getTimestampNs());
    }

    @Test
    void shouldNotUpdateOperState_whenApplyingOlderEvent() {
        LldpNeighborsEvent event1 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event1.setCapabilityEnabled(true);
        LldpNeighborsEvent event2 = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event2.setCapabilityEnabled(false);
        event2.setTimestamp(0L);

        neighborInfo.apply(event1);
        neighborInfo.apply(event2);

        assertEquals(event1.getCapabilityEnabled(), neighborInfo.getCapabilityEnabled().getValue());
        assertEquals(event1.getTimestamp(), neighborInfo.getCapabilityEnabled().getTimestampNs());
    }

    @Test
    void shouldUpdateMultipleFields_inSingleEvent() {
        LldpNeighborsEvent event = createLldpNeighborsEvent("ethernet-1/1", "neighbor1", null);
        event.setSystemName("router2");
        event.setPortId("eth1/1");
        event.setChassisId("AA:BB:CC:DD:EE:FF");
        event.setPortIdType(PortIdType.MAC_ADDRESS);
        event.setChassisIdType(ChassisIdType.NETWORK_ADDRESS);
        event.setCapabilityEnabled(true);

        neighborInfo.apply(event);

        assertEquals(event.getSystemName(), neighborInfo.getSystemName());
        assertEquals(event.getPortId(), neighborInfo.getPortId());
        assertEquals(event.getChassisId(), neighborInfo.getChassisId());
        assertEquals(event.getPortIdType(), neighborInfo.getPortIdType());
        assertEquals(event.getChassisIdType(), neighborInfo.getChassisIdType());
        assertEquals(event.getCapabilityEnabled(), neighborInfo.getCapabilityEnabled().getValue());
    }

    private LldpNeighborsEvent createLldpNeighborsEvent(String interfaceName, String neighborId, LldpSystemCapability capabilityName) {
        LldpNeighborsEvent event = new LldpNeighborsEvent();
        event.setInterfaceName(interfaceName);
        event.setNeighborId(neighborId);
        event.setCapabilityName(capabilityName);
        event.setTimestamp(1000L);
        event.setNodeId("testNode");
        event.setSource("testSource");
        event.setName("lldp_neighbors");
        return event;
    }
}
