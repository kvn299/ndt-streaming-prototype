package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class InterfaceIfIndexEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoInterfaceIfIndexEvent() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_ifindex",
                        "timestamp": 1760630823670083000,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_ifindex"
                        },
                        "values": {
                            "ifindex": 42
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(InterfaceIfIndexEvent.class, result[0]);

        InterfaceIfIndexEvent event = (InterfaceIfIndexEvent) result[0];
        assertEquals("interface_ifindex", event.getName());
        assertEquals(1760630823670083000L, event.getTimestamp());
        assertEquals("srl1:57401", event.getSource());
        assertEquals("srl1", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(42L, event.getIfIndex());
    }

    @Test
    void shouldDeserializeIntoInterfaceIfIndexEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_ifindex",
                        "timestamp": 1760630823670434000,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "interface_ifindex"
                        },
                        "values": {
                            "ifindex": 10
                        }
                    },
                    {
                        "name": "interface_ifindex",
                        "timestamp": 1760630823670434000,
                        "tags": {
                            "interface_name": "ethernet-1/3",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "interface_ifindex"
                        },
                        "values": {
                            "ifindex": 11
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(InterfaceIfIndexEvent.class, result[0]);
        assertInstanceOf(InterfaceIfIndexEvent.class, result[1]);

        InterfaceIfIndexEvent event1 = (InterfaceIfIndexEvent) result[0];
        assertEquals("ethernet-1/2", event1.getInterfaceName());
        assertEquals(10L, event1.getIfIndex());

        InterfaceIfIndexEvent event2 = (InterfaceIfIndexEvent) result[1];
        assertEquals("ethernet-1/3", event2.getInterfaceName());
        assertEquals(11L, event2.getIfIndex());
    }

    @Test
    void shouldDeserializeIntoInterfaceIfIndexEvent_whenValuesIsNull() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_ifindex",
                        "timestamp": 1760630823670083000,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl2",
                            "source": "srl2:57401",
                            "subscription-name": "interface_ifindex"
                        },
                        "values": null
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(InterfaceIfIndexEvent.class, result[0]);

        InterfaceIfIndexEvent event = (InterfaceIfIndexEvent) result[0];
        assertEquals("ethernet-1/2", event.getInterfaceName());
        assertNull(event.getIfIndex());
    }
}
