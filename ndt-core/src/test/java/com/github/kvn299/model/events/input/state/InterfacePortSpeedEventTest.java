package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.common.enums.PortSpeed;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class InterfacePortSpeedEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoInterfacePortSpeedEvent_when100G() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_port_speed",
                        "timestamp": 1760630823670083000,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_port_speed"
                        },
                        "values": {
                            "port-speed": "100G"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(InterfacePortSpeedEvent.class, result[0]);

        InterfacePortSpeedEvent event = (InterfacePortSpeedEvent) result[0];
        assertEquals("interface_port_speed", event.getName());
        assertEquals(1760630823670083000L, event.getTimestamp());
        assertEquals("srl1:57401", event.getSource());
        assertEquals("srl1", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(PortSpeed.SPEED_100G, event.getPortSpeed());
        assertEquals(100_000_000_000L, event.getPortSpeed().getBitsPerSecond());
    }

    @Test
    void shouldDeserializeIntoInterfacePortSpeedEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_port_speed",
                        "timestamp": 1760630823670434000,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_port_speed"
                        },
                        "values": {
                            "port-speed": "100G"
                        }
                    },
                    {
                        "name": "interface_port_speed",
                        "timestamp": 1760630823670434000,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_port_speed"
                        },
                        "values": {
                            "port-speed": "25G"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(InterfacePortSpeedEvent.class, result[0]);
        assertInstanceOf(InterfacePortSpeedEvent.class, result[1]);

        InterfacePortSpeedEvent event1 = (InterfacePortSpeedEvent) result[0];
        assertEquals("ethernet-1/1", event1.getInterfaceName());
        assertEquals(PortSpeed.SPEED_100G, event1.getPortSpeed());

        InterfacePortSpeedEvent event2 = (InterfacePortSpeedEvent) result[1];
        assertEquals("ethernet-1/2", event2.getInterfaceName());
        assertEquals(PortSpeed.SPEED_25G, event2.getPortSpeed());
    }

    @Test
    void shouldThrowException_whenPortSpeedValueIsInvalid() {
        String json = """
                [
                    {
                        "name": "interface_port_speed",
                        "timestamp": 1760630823670083000,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_port_speed"
                        },
                        "values": {
                            "port-speed": "invalid"
                        }
                    }
                ]
                """;

        assertThrows(IOException.class, () -> schema.deserialize(json.getBytes()));
    }
}
