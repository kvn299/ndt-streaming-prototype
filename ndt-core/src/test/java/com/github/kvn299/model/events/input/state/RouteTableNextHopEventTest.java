package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.common.enums.FibNexthopType;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class RouteTableNextHopEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoRouteTableNextHopEvent_whenInputIsValid_typeIsDirect() throws IOException {
        String json = """
                [
                    {
                        "name": "route_table_next_hop",
                        "timestamp": 1760630823887927000,
                        "tags": {
                            "network-instance_name": "default",
                            "next-hop_index": "52317175743",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "route_table_next_hop"
                        },
                        "values": {
                            "ip-address": "192.168.0.4",
                            "resource-allocation-failed": false,
                            "subinterface": "ethernet-1/2.0",
                            "type": "direct"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(RouteTableNextHopEvent.class, result[0]);

        RouteTableNextHopEvent event = (RouteTableNextHopEvent) result[0];
        assertEquals("route_table_next_hop", event.getName());
        assertEquals(1760630823887927000L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("default", event.getNetworkInstanceName());
        assertEquals(52317175743L, event.getNextHopIndex());
        assertEquals(FibNexthopType.DIRECT, event.getType());
        assertEquals("ethernet-1/2.0", event.getSubinterface());
        assertNotNull(event.getResourceAllocationFailed());
        assertFalse(event.getResourceAllocationFailed());
    }

    @Test
    void shouldDeserializeIntoRouteTableNextHopEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "route_table_next_hop",
                        "timestamp": 1760630823888438500,
                        "tags": {
                            "network-instance_name": "default",
                            "next-hop_index": "52317175745",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "route_table_next_hop"
                        },
                        "values": {
                            "ip-address": "192.168.0.5",
                            "resource-allocation-failed": false,
                            "type": "indirect"
                        }
                    },
                    {
                        "name": "route_table_next_hop",
                        "timestamp": 1760630823888438500,
                        "tags": {
                            "network-instance_name": "default",
                            "next-hop_index": "52317175745",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "route_table_next_hop"
                        },
                        "values": {
                            "resolved": true
                        }
                    },
                    {
                        "name": "route_table_next_hop",
                        "timestamp": 1760630823888438500,
                        "tags": {
                            "network-instance_name": "default",
                            "next-hop_index": "52317175745",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "route_table_next_hop"
                        },
                        "values": {
                            "ip-prefix": "192.168.0.4/31",
                            "next-hop-group": "52317175746",
                            "route-owner": "net_inst_mgr",
                            "route-type": "local"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(3, result.length);

        // First event: type indirect
        RouteTableNextHopEvent event1 = (RouteTableNextHopEvent) result[0];
        assertEquals(FibNexthopType.INDIRECT, event1.getType());
        assertNotNull(event1.getResourceAllocationFailed());
        assertFalse(event1.getResourceAllocationFailed());

        // Second event: resolved true
        RouteTableNextHopEvent event2 = (RouteTableNextHopEvent) result[1];
        assertNotNull(event2.getResolved());
        assertTrue(event2.getResolved());

        // Third event: next-hop-group
        RouteTableNextHopEvent event3 = (RouteTableNextHopEvent) result[2];
        assertEquals(52317175746L, event3.getNextHopGroup());
    }

    @Test
    void shouldDeserializeIntoRouteTableNextHopEvent_whenInputIsValid_typeIsExtract() throws IOException {
        String json = """
                [
                    {
                        "name": "route_table_next_hop",
                        "timestamp": 1760630823888489000,
                        "tags": {
                            "network-instance_name": "default",
                            "next-hop_index": "52317175746",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "route_table_next_hop"
                        },
                        "values": {
                            "resource-allocation-failed": false,
                            "type": "extract"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        RouteTableNextHopEvent event = (RouteTableNextHopEvent) result[0];
        assertEquals(FibNexthopType.EXTRACT, event.getType());
        assertNotNull(event.getResourceAllocationFailed());
        assertFalse(event.getResourceAllocationFailed());
        assertNull(event.getSubinterface());
    }
}
