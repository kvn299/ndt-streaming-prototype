package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class RouteTableNextHopGroupEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoRouteTableNextHopGroupEvent_whenInputIsValid_backupInfoPresent() throws IOException {
        String json = """
                [
                    {
                        "name": "route_table_next_hop_group",
                        "timestamp": 1760630823391253000,
                        "tags": {
                            "network-instance_name": "default",
                            "next-hop-group_index": "52317175751",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "route_table_next_hop_group"
                        },
                        "values": {
                            "backup-active": false,
                            "backup-next-hop-group": "0"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(RouteTableNextHopGroupEvent.class, result[0]);

        RouteTableNextHopGroupEvent event = (RouteTableNextHopGroupEvent) result[0];
        assertEquals("route_table_next_hop_group", event.getName());
        assertEquals(1760630823391253000L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("default", event.getNetworkInstanceName());
        assertEquals(52317175751L, event.getNextHopGroupIndex());
        assertNull(event.getNextHopId());
        assertNotNull(event.getBackupActive());
        assertFalse(event.getBackupActive());
        assertEquals(0L, event.getBackupNextHopGroup());
    }

    @Test
    void shouldDeserializeIntoRouteTableNextHopGroupEvent_whenInputIsValid_nextHopMemberPresent() throws IOException {
        String json = """
                [
                  {
                    "name": "route_table_next_hop_group",
                    "timestamp": 1760630823391253000,
                    "tags": {
                      "network-instance_name": "default",
                      "next-hop-group_index": "52317175751",
                      "next-hop_id": "0",
                      "node-id": "srl3",
                      "source": "srl3:57401",
                      "subscription-name": "route_table_next_hop_group"
                    },
                    "values": {
                      "next-hop": "52317175749",
                      "resolved": "not-applicable",
                      "resource-allocation-failed": false
                    }
                  }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        RouteTableNextHopGroupEvent event = (RouteTableNextHopGroupEvent) result[0];
        assertEquals(52317175751L, event.getNextHopGroupIndex());
        assertEquals(0, event.getNextHopId());
        assertEquals(52317175749L, event.getNextHop());
    }

    @Test
    void shouldDeserializeIntoRouteTableNextHopGroupEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                  {
                    "name": "route_table_next_hop_group",
                    "timestamp": 1760630823391253000,
                    "tags": {
                      "network-instance_name": "default",
                      "next-hop-group_index": "52317175752",
                      "node-id": "srl3",
                      "source": "srl3:57401",
                      "subscription-name": "route_table_next_hop_group"
                    },
                    "values": {
                      "backup-active": false,
                      "backup-next-hop-group": "0"
                    }
                  },
                  {
                    "name": "route_table_next_hop_group",
                    "timestamp": 1760630823391253000,
                    "tags": {
                      "network-instance_name": "default",
                      "next-hop-group_index": "52317175752",
                      "node-id": "srl3",
                      "source": "srl3:57401",
                      "subscription-name": "route_table_next_hop_group"
                    },
                    "values": {
                      "last-failed-operation-type": "none",
                      "last-successful-operation-timestamp": "2025-10-16T15:59:56.369Z",
                      "last-successful-operation-type": "add",
                      "pending-operation-type": "none"
                    }
                  },
                  {
                    "name": "route_table_next_hop_group",
                    "timestamp": 1760630823391253000,
                    "tags": {
                      "network-instance_name": "default",
                      "next-hop-group_index": "52317175752",
                      "next-hop_id": "0",
                      "node-id": "srl3",
                      "source": "srl3:57401",
                      "subscription-name": "route_table_next_hop_group"
                    },
                    "values": {
                      "next-hop": "52317175750",
                      "resolved": "not-applicable",
                      "resource-allocation-failed": false
                    }
                  }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(3, result.length);

        // First event: group-level backup info (no next-hop_id)
        RouteTableNextHopGroupEvent event1 = (RouteTableNextHopGroupEvent) result[0];
        assertEquals(52317175752L, event1.getNextHopGroupIndex());
        assertNull(event1.getNextHopId());
        assertNotNull(event1.getBackupActive());
        assertFalse(event1.getBackupActive());
        assertEquals(0L, event1.getBackupNextHopGroup());

        // Second event: group-level fib-programming info (no next-hop_id)
        RouteTableNextHopGroupEvent event2 = (RouteTableNextHopGroupEvent) result[1];
        assertEquals(52317175752L, event2.getNextHopGroupIndex());
        assertNull(event2.getNextHopId());

        // Third event: next-hop member (has next-hop_id)
        RouteTableNextHopGroupEvent event3 = (RouteTableNextHopGroupEvent) result[2];
        assertEquals(52317175752L, event3.getNextHopGroupIndex());
        assertEquals(0, event3.getNextHopId());
        assertEquals(52317175750L, event3.getNextHop());
    }

    @Test
    void shouldDeserializeIntoRouteTableNextHopGroupEvents_whenGroupHasMultipleMembers() throws IOException {
        String json = """
                [
                  {
                    "name": "route_table_next_hop_group",
                    "timestamp": 1760630823658428400,
                    "tags": {
                      "network-instance_name": "default",
                      "next-hop-group_index": "52317191338",
                      "next-hop_id": "0",
                      "node-id": "srl1",
                      "source": "srl1:57401",
                      "subscription-name": "route_table_next_hop_group"
                    },
                    "values": {
                      "next-hop": "52317191349",
                      "resolved": "true",
                      "resource-allocation-failed": false
                    }
                  },
                  {
                    "name": "route_table_next_hop_group",
                    "timestamp": 1760630823658428400,
                    "tags": {
                      "network-instance_name": "default",
                      "next-hop-group_index": "52317191338",
                      "next-hop_id": "1",
                      "node-id": "srl1",
                      "source": "srl1:57401",
                      "subscription-name": "route_table_next_hop_group"
                    },
                    "values": {
                      "next-hop": "52317191345",
                      "resolved": "true",
                      "resource-allocation-failed": false
                    }
                  }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);

        RouteTableNextHopGroupEvent event1 = (RouteTableNextHopGroupEvent) result[0];
        assertEquals(52317191338L, event1.getNextHopGroupIndex());
        assertEquals(0, event1.getNextHopId());
        assertEquals(52317191349L, event1.getNextHop());

        RouteTableNextHopGroupEvent event2 = (RouteTableNextHopGroupEvent) result[1];
        assertEquals(52317191338L, event2.getNextHopGroupIndex());
        assertEquals(1, event2.getNextHopId());
        assertEquals(52317191345L, event2.getNextHop());
    }
}
