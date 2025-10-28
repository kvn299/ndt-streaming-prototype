package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class AftIpv4EntryEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoAftIpv4EntryEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "aft_ipv4_entry",
                        "timestamp": 1760630823630174700,
                        "tags": {
                            "ipv4-entry_prefix": "192.168.0.3/32",
                            "network-instance_name": "default",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "aft_ipv4_entry"
                        },
                        "values": {
                            "next-hop-group": "52317175753",
                            "next-hop-group-network-instance": "default",
                            "origin-network-instance": "default",
                            "origin-protocol": "host"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(AftIpv4EntryEvent.class, result[0]);

        AftIpv4EntryEvent event = (AftIpv4EntryEvent) result[0];
        assertEquals("aft_ipv4_entry", event.getName());
        assertEquals(1760630823630174700L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("default", event.getNetworkInstanceName());
        assertEquals("192.168.0.3/32", event.getIpv4EntryPrefix());
        assertEquals(52317175753L, event.getNextHopGroup());
        assertEquals("default", event.getNextHopGroupNetworkInstance());
        assertEquals("host", event.getOriginProtocol());
    }

    @Test
    void shouldDeserializeIntoAftIpv4EntryEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "aft_ipv4_entry",
                        "timestamp": 1760630823630174700,
                        "tags": {
                            "ipv4-entry_prefix": "192.168.0.3/32",
                            "network-instance_name": "default",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "aft_ipv4_entry"
                        },
                        "values": {
                            "next-hop-group": "52317175753",
                            "next-hop-group-network-instance": "default",
                            "origin-network-instance": "default",
                            "origin-protocol": "host"
                        }
                    },
                    {
                        "name": "aft_ipv4_entry",
                        "timestamp": 1760630823630174800,
                        "tags": {
                            "ipv4-entry_prefix": "192.168.10.0/24",
                            "network-instance_name": "default",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "aft_ipv4_entry"
                        },
                        "values": {
                            "next-hop-group": "52317175754",
                            "next-hop-group-network-instance": "default",
                            "origin-protocol": "static"
                        }
                    },
                    {
                        "name": "aft_ipv4_entry",
                        "timestamp": 1760630823630174900,
                        "tags": {
                            "ipv4-entry_prefix": "192.168.30.0/24",
                            "network-instance_name": "default",
                            "node-id": "srl2",
                            "source": "srl2:57401",
                            "subscription-name": "aft_ipv4_entry"
                        },
                        "values": {
                            "next-hop-group": "52317175755",
                            "next-hop-group-network-instance": "default",
                            "origin-protocol": "host"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(3, result.length);

        AftIpv4EntryEvent event1 = (AftIpv4EntryEvent) result[0];
        assertEquals("aft_ipv4_entry", event1.getName());
        assertEquals(1760630823630174700L, event1.getTimestamp());
        assertEquals("srl3:57401", event1.getSource());
        assertEquals("srl3", event1.getNodeId());
        assertEquals("default", event1.getNetworkInstanceName());
        assertEquals("192.168.0.3/32", event1.getIpv4EntryPrefix());
        assertEquals(52317175753L, event1.getNextHopGroup());
        assertEquals("default", event1.getNextHopGroupNetworkInstance());
        assertEquals("host", event1.getOriginProtocol());

        AftIpv4EntryEvent event2 = (AftIpv4EntryEvent) result[1];
        assertEquals("aft_ipv4_entry", event2.getName());
        assertEquals(1760630823630174800L, event2.getTimestamp());
        assertEquals("srl1:57401", event2.getSource());
        assertEquals("srl1", event2.getNodeId());
        assertEquals("default", event2.getNetworkInstanceName());
        assertEquals("192.168.10.0/24", event2.getIpv4EntryPrefix());
        assertEquals(52317175754L, event2.getNextHopGroup());
        assertEquals("default", event2.getNextHopGroupNetworkInstance());
        assertEquals("static", event2.getOriginProtocol());

        AftIpv4EntryEvent event3 = (AftIpv4EntryEvent) result[2];
        assertEquals("aft_ipv4_entry", event3.getName());
        assertEquals(1760630823630174900L, event3.getTimestamp());
        assertEquals("srl2:57401", event3.getSource());
        assertEquals("srl2", event3.getNodeId());
        assertEquals("default", event3.getNetworkInstanceName());
        assertEquals("192.168.30.0/24", event3.getIpv4EntryPrefix());
        assertEquals(52317175755L, event3.getNextHopGroup());
        assertEquals("default", event3.getNextHopGroupNetworkInstance());
        assertEquals("host", event3.getOriginProtocol());
    }

}
