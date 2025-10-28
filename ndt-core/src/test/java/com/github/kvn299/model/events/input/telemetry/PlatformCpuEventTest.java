package com.github.kvn299.model.events.input.telemetry;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class PlatformCpuEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoPlatformCpuEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "platform_cpu",
                        "timestamp": 1760630823546917041,
                        "tags": {
                            "control_slot": "A",
                            "cpu_index": "all",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "platform_cpu"
                        },
                        "values": {
                            "instant": 67,
                            "average-1": 9
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(PlatformCpuEvent.class, result[0]);

        PlatformCpuEvent event = (PlatformCpuEvent) result[0];
        assertEquals("platform_cpu", event.getName());
        assertEquals(1760630823546917041L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("A", event.getControlSlot());
        assertEquals("all", event.getCpuIndex());
        assertEquals(67, event.getInstant());
        assertEquals(9, event.getAveragePerMinute());
    }

    @Test
    void shouldDeserializeIntoPlatformCpuEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "platform_cpu",
                        "timestamp": 1760630823546917041,
                        "tags": {
                            "control_slot": "A",
                            "cpu_index": "all",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "platform_cpu"
                        },
                        "values": {
                            "instant": 45,
                            "average-1": 12
                        }
                    },
                    {
                        "name": "platform_cpu",
                        "timestamp": 1760630823546917041,
                        "tags": {
                            "control_slot": "B",
                            "cpu_index": "all",
                            "node-id": "srl2",
                            "source": "srl2:57401",
                            "subscription-name": "platform_cpu"
                        },
                        "values": {
                            "instant": 78,
                            "average-1": 25
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(PlatformCpuEvent.class, result[0]);
        assertInstanceOf(PlatformCpuEvent.class, result[1]);

        PlatformCpuEvent event1 = (PlatformCpuEvent) result[0];
        assertEquals("srl1:57401", event1.getSource());
        assertEquals("srl1", event1.getNodeId());
        assertEquals("A", event1.getControlSlot());
        assertEquals(45, event1.getInstant());
        assertEquals(12, event1.getAveragePerMinute());

        PlatformCpuEvent event2 = (PlatformCpuEvent) result[1];
        assertEquals("srl2:57401", event2.getSource());
        assertEquals("srl2", event2.getNodeId());
        assertEquals("B", event2.getControlSlot());
        assertEquals(78, event2.getInstant());
        assertEquals(25, event2.getAveragePerMinute());
    }
}
