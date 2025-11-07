package com.github.kvn299.model.events.input.telemetry;

import com.github.kvn299.model.common.enums.IcmpType;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class IcmpStatsEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoIcmpStatsEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "icmp_stats",
                        "timestamp": 1760630823506355788,
                        "tags": {
                            "network-instance_name": "default",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "icmp_stats",
                            "type_name": "echo-reply"
                        },
                        "values": {
                            "in-packets": "42",
                            "out-packets": "38",
                            "out-error-packets": "2"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(IcmpStatsEvent.class, result[0]);

        IcmpStatsEvent event = (IcmpStatsEvent) result[0];
        assertEquals("icmp_stats", event.getName());
        assertEquals(1760630823506355788L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("default", event.getNetworkInstanceName());
        assertEquals(IcmpType.ECHO_REPLY, event.getType());
        assertEquals(42L, event.getInPackets());
        assertEquals(38L, event.getOutPackets());
        assertEquals(2L, event.getOutErrorPackets());
    }

    @Test
    void shouldDeserializeIntoIcmpStatsEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "icmp_stats",
                        "timestamp": 1760630823506355788,
                        "tags": {
                            "network-instance_name": "default",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "icmp_stats",
                            "type_name": "dest-unreachable"
                        },
                        "values": {
                            "in-packets": "5",
                            "out-packets": "3",
                            "out-error-packets": "1"
                        }
                    },
                    {
                        "name": "icmp_stats",
                        "timestamp": 1760630823506355788,
                        "tags": {
                            "network-instance_name": "default",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "icmp_stats",
                            "type_name": "time-exceeded"
                        },
                        "values": {
                            "in-packets": "12",
                            "out-packets": "8",
                            "out-error-packets": "0"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(IcmpStatsEvent.class, result[0]);
        assertInstanceOf(IcmpStatsEvent.class, result[1]);

        IcmpStatsEvent event1 = (IcmpStatsEvent) result[0];
        assertEquals(IcmpType.DEST_UNREACHABLE, event1.getType());
        assertEquals(5L, event1.getInPackets());

        IcmpStatsEvent event2 = (IcmpStatsEvent) result[1];
        assertEquals(IcmpType.TIME_EXCEEDED, event2.getType());
        assertEquals(12L, event2.getInPackets());
    }

    @Test
    void shouldThrowException_whenIcmpTypeIsInvalid() {
        String json = """
                [
                    {
                        "name": "icmp_stats",
                        "timestamp": 1760630823506355788,
                        "tags": {
                            "network-instance_name": "default",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "icmp_stats",
                            "type_name": "invalid-type"
                        },
                        "values": {
                            "in-packets": "0",
                            "out-packets": "0",
                            "out-error-packets": "0"
                        }
                    }
                ]
                """;

        assertThrows(IOException.class, () -> schema.deserialize(json.getBytes()));
    }
}
