package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class InterfaceIpv4AddressEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoInterfaceIpv4AddressEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_ipv4_address",
                        "timestamp": 1760630823453089800,
                        "tags": {
                            "address_ip-prefix": "192.168.0.3/31",
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subinterface_index": "0",
                            "subscription-name": "interface_ipv4_address"
                        },
                        "values": {
                            "origin": "static",
                            "primary": true,
                            "status": "preferred"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(InterfaceIpv4AddressEvent.class, result[0]);

        InterfaceIpv4AddressEvent event = (InterfaceIpv4AddressEvent) result[0];
        assertEquals("interface_ipv4_address", event.getName());
        assertEquals(1760630823453089800L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(0, event.getSubinterfaceIndex());
        assertEquals("192.168.0.3/31", event.getAddressIpPrefix());
    }

    @Test
    void shouldDeserializeIntoInterfaceIpv4AddressEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_ipv4_address",
                        "timestamp": 1760630823513264400,
                        "tags": {
                            "address_ip-prefix": "192.168.10.1/24",
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "interface_ipv4_address"
                        },
                        "values": {
                            "origin": "static",
                            "primary": true,
                            "status": "preferred"
                        }
                    },
                    {
                        "name": "interface_ipv4_address",
                        "timestamp": 1760630823513264400,
                        "tags": {
                            "address_ip-prefix": "192.168.0.2/31",
                            "interface_name": "ethernet-1/3",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "interface_ipv4_address"
                        },
                        "values": {
                            "origin": "static",
                            "primary": true,
                            "status": "preferred"
                        }
                    },
                    {
                        "name": "interface_ipv4_address",
                        "timestamp": 1760630823513264400,
                        "tags": {
                            "address_ip-prefix": "172.20.20.6/24",
                            "interface_name": "mgmt0",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "interface_ipv4_address"
                        },
                        "values": {
                            "origin": "dhcp",
                            "status": "preferred"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(3, result.length);

        InterfaceIpv4AddressEvent event1 = (InterfaceIpv4AddressEvent) result[0];
        assertEquals("interface_ipv4_address", event1.getName());
        assertEquals(1760630823513264400L, event1.getTimestamp());
        assertEquals("srl1:57401", event1.getSource());
        assertEquals("srl1", event1.getNodeId());
        assertEquals("ethernet-1/2", event1.getInterfaceName());
        assertEquals(0, event1.getSubinterfaceIndex());
        assertEquals("192.168.10.1/24", event1.getAddressIpPrefix());

        InterfaceIpv4AddressEvent event2 = (InterfaceIpv4AddressEvent) result[1];
        assertEquals("interface_ipv4_address", event2.getName());
        assertEquals(1760630823513264400L, event2.getTimestamp());
        assertEquals("srl1:57401", event2.getSource());
        assertEquals("srl1", event2.getNodeId());
        assertEquals("ethernet-1/3", event2.getInterfaceName());
        assertEquals(0, event2.getSubinterfaceIndex());
        assertEquals("192.168.0.2/31", event2.getAddressIpPrefix());

        InterfaceIpv4AddressEvent event3 = (InterfaceIpv4AddressEvent) result[2];
        assertEquals("interface_ipv4_address", event3.getName());
        assertEquals(1760630823513264400L, event3.getTimestamp());
        assertEquals("srl1:57401", event3.getSource());
        assertEquals("srl1", event3.getNodeId());
        assertEquals("mgmt0", event3.getInterfaceName());
        assertEquals(0, event3.getSubinterfaceIndex());
        assertEquals("172.20.20.6/24", event3.getAddressIpPrefix());
    }
}
