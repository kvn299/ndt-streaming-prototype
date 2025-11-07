package com.github.kvn299.model.events.input.topology;

import com.github.kvn299.model.common.enums.ChassisIdType;
import com.github.kvn299.model.common.enums.LldpSystemCapability;
import com.github.kvn299.model.common.enums.PortIdType;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class LldpNeighborsEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoLldpNeighborsEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "lldp_neighbors",
                        "timestamp": 1760630823420216356,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "neighbor_id": "1A:7C:03:FF:00:00",
                            "capability_name": "ROUTER",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "lldp_neighbors"
                        },
                        "values": {
                            "chassis-id": "1A:7C:03:FF:00:00",
                            "chassis-id-type": "MAC_ADDRESS",
                            "port-id": "ethernet-1/1",
                            "port-id-type": "INTERFACE_NAME",
                            "system-name": "srl2",
                            "enabled": true
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(LldpNeighborsEvent.class, result[0]);

        LldpNeighborsEvent event = (LldpNeighborsEvent) result[0];
        assertEquals("lldp_neighbors", event.getName());
        assertEquals(1760630823420216356L, event.getTimestamp());
        assertEquals("srl1:57401", event.getSource());
        assertEquals("srl1", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals("1A:7C:03:FF:00:00", event.getNeighborId());
        assertEquals(LldpSystemCapability.ROUTER, event.getCapabilityName());
        assertEquals("1A:7C:03:FF:00:00", event.getChassisId());
        assertEquals(ChassisIdType.MAC_ADDRESS, event.getChassisIdType());
        assertEquals("ethernet-1/1", event.getPortId());
        assertEquals(PortIdType.INTERFACE_NAME, event.getPortIdType());
        assertEquals("srl2", event.getSystemName());
        assertEquals(true, event.getCapabilityEnabled());
    }

    @Test
    void shouldDeserializeIntoLldpNeighborsEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "lldp_neighbors",
                        "timestamp": 1760630823420216356,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "neighbor_id": "1A:7C:03:FF:00:00",
                            "capability_name": "ROUTER",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "lldp_neighbors"
                        },
                        "values": {
                            "chassis-id": "1A:7C:03:FF:00:00",
                            "chassis-id-type": "MAC_ADDRESS",
                            "port-id": "ethernet-1/1",
                            "port-id-type": "INTERFACE_NAME",
                            "system-name": "srl2",
                            "enabled": false
                        }
                    },
                    {
                        "name": "lldp_neighbors",
                        "timestamp": 1760630823420216357,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "neighbor_id": "1A:7C:04:FF:00:00",
                            "capability_name": "MAC_BRIDGE",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "lldp_neighbors"
                        },
                        "values": {
                            "chassis-id": "1A:7C:04:FF:00:00",
                            "chassis-id-type": "NETWORK_ADDRESS",
                            "port-id": "ethernet-1/2",
                            "port-id-type": "MAC_ADDRESS",
                            "system-name": "srl3",
                            "enabled": true
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(LldpNeighborsEvent.class, result[0]);
        assertInstanceOf(LldpNeighborsEvent.class, result[1]);

        LldpNeighborsEvent event1 = (LldpNeighborsEvent) result[0];
        assertEquals("ethernet-1/1", event1.getInterfaceName());
        assertEquals(LldpSystemCapability.ROUTER, event1.getCapabilityName());
        assertEquals("srl2", event1.getSystemName());

        LldpNeighborsEvent event2 = (LldpNeighborsEvent) result[1];
        assertEquals("ethernet-1/2", event2.getInterfaceName());
        assertEquals(LldpSystemCapability.MAC_BRIDGE, event2.getCapabilityName());
        assertEquals("srl3", event2.getSystemName());
    }

    @Test
    void shouldThrowException_whenCapabilityNameIsInvalid() {
        String json = """
                [
                    {
                        "name": "lldp_neighbors",
                        "timestamp": 1760630823420216356,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "neighbor_id": "1A:7C:03:FF:00:00",
                            "capability_name": "INVALID_CAPABILITY",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "lldp_neighbors"
                        },
                        "values": {
                            "chassis-id": "1A:7C:03:FF:00:00",
                            "system-name": "srl2"
                        }
                    }
                ]
                """;

        assertThrows(IOException.class, () -> schema.deserialize(json.getBytes()));
    }
}
