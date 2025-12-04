package com.github.kvn299.model.events.input.telemetry;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class SubinterfaceStatsEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoSubinterfaceStatsEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "subinterface_stats",
                        "timestamp": 1760630823614081748,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_stats"
                        },
                        "values": {
                            "in-octets": "280",
                            "out-octets": "512",
                            "in-packets": "4",
                            "out-packets": "8",
                            "in-discarded-packets": "1",
                            "out-discarded-packets": "2",
                            "in-error-packets": "1",
                            "out-error-packets": "2",
                            "in-forwarded-packets": "100",
                            "out-forwarded-packets": "200",
                            "in-forwarded-octets": "10000",
                            "out-forwarded-octets": "20000"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(SubinterfaceStatsEvent.class, result[0]);

        SubinterfaceStatsEvent event = (SubinterfaceStatsEvent) result[0];
        assertEquals("subinterface_stats", event.getName());
        assertEquals(1760630823614081748L, event.getTimestamp());
        assertEquals("srl1:57401", event.getSource());
        assertEquals("srl1", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(0, event.getSubinterfaceIndex());
        assertEquals(280L, event.getInOctets());
        assertEquals(512L, event.getOutOctets());
        assertEquals(4L, event.getInPackets());
        assertEquals(8L, event.getOutPackets());
        assertEquals(1L, event.getInDiscardedPackets());
        assertEquals(2L, event.getOutDiscardedPackets());
        assertEquals(1L, event.getInErrorPackets());
        assertEquals(2L, event.getOutErrorPackets());
        assertEquals(100L, event.getInForwardedPackets());
        assertEquals(200L, event.getOutForwardedPackets());
        assertEquals(10000L, event.getInForwardedOctets());
        assertEquals(20000L, event.getOutForwardedOctets());
    }

    @Test
    void shouldDeserializeIntoSubinterfaceStatsEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "subinterface_stats",
                        "timestamp": 1760630823614081748,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_stats"
                        },
                        "values": {
                            "in-packets": "4",
                            "in-octets": "280"
                        }
                    },
                    {
                        "name": "subinterface_stats",
                        "timestamp": 1760630823614447386,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_stats"
                        },
                        "values": {
                            "out-packets": "10",
                            "out-octets": "1024"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(SubinterfaceStatsEvent.class, result[0]);
        assertInstanceOf(SubinterfaceStatsEvent.class, result[1]);

        SubinterfaceStatsEvent event1 = (SubinterfaceStatsEvent) result[0];
        assertEquals("ethernet-1/1", event1.getInterfaceName());
        assertEquals(4L, event1.getInPackets());
        assertEquals(280L, event1.getInOctets());

        SubinterfaceStatsEvent event2 = (SubinterfaceStatsEvent) result[1];
        assertEquals("ethernet-1/2", event2.getInterfaceName());
        assertEquals(10L, event2.getOutPackets());
        assertEquals(1024L, event2.getOutOctets());
    }
}
