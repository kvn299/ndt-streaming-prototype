package com.github.kvn299.model.events.input.telemetry;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class PlatformMemoryEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoPlatformMemoryEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "platform_memory",
                        "timestamp": 1760630843475434129,
                        "tags": {
                            "control_slot": "A",
                            "node-id": "srl2",
                            "source": "srl2:57401",
                            "subscription-name": "platform_memory"
                        },
                        "values": {
                            "free": "6454054912",
                            "utilization": 61,
                            "physical": "16730238976"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(PlatformMemoryEvent.class, result[0]);

        PlatformMemoryEvent event = (PlatformMemoryEvent) result[0];
        assertEquals("platform_memory", event.getName());
        assertEquals(1760630843475434129L, event.getTimestamp());
        assertEquals("srl2:57401", event.getSource());
        assertEquals("srl2", event.getNodeId());
        assertEquals("A", event.getControlSlot());
        assertEquals(6454054912L, event.getFree());
        assertEquals(61L, event.getUtilization());
        assertEquals(16730238976L, event.getPhysical());
    }

    @Test
    void shouldDeserializeIntoPlatformMemoryEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "platform_memory",
                        "timestamp": 1760630843475434129,
                        "tags": {
                            "control_slot": "A",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "platform_memory"
                        },
                        "values": {
                            "free": "5368709120",
                            "utilization": 55,
                            "physical": "16730238976"
                        }
                    },
                    {
                        "name": "platform_memory",
                        "timestamp": 1760630843475434129,
                        "tags": {
                            "control_slot": "B",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "platform_memory"
                        },
                        "values": {
                            "free": "7516192768",
                            "utilization": 72,
                            "physical": "16730238976"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(PlatformMemoryEvent.class, result[0]);
        assertInstanceOf(PlatformMemoryEvent.class, result[1]);

        PlatformMemoryEvent event1 = (PlatformMemoryEvent) result[0];
        assertEquals("srl1:57401", event1.getSource());
        assertEquals("srl1", event1.getNodeId());
        assertEquals("A", event1.getControlSlot());
        assertEquals(5368709120L, event1.getFree());
        assertEquals(55L, event1.getUtilization());
        assertEquals(16730238976L, event1.getPhysical());

        PlatformMemoryEvent event2 = (PlatformMemoryEvent) result[1];
        assertEquals("srl3:57401", event2.getSource());
        assertEquals("srl3", event2.getNodeId());
        assertEquals("B", event2.getControlSlot());
        assertEquals(7516192768L, event2.getFree());
        assertEquals(72L, event2.getUtilization());
        assertEquals(16730238976L, event2.getPhysical());
    }
}
