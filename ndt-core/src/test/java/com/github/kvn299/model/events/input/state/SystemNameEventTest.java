package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class SystemNameEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoSystemNameEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "system_name",
                        "timestamp": 1760630823759449300,
                        "tags": {
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "system_name"
                        },
                        "values": {
                            "host-name": "srl3",
                            "domain-name": "mock-domain.com"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(SystemNameEvent.class, result[0]);

        SystemNameEvent event = (SystemNameEvent) result[0];
        assertEquals("system_name", event.getName());
        assertEquals(1760630823759449300L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("srl3", event.getHostName());
        assertEquals("mock-domain.com", event.getDomainName());
    }

    @Test
    void shouldDeserializeIntoSystemNameEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "system_name",
                        "timestamp": 1760630823759449300,
                        "tags": {
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "system_name"
                        },
                        "values": {
                            "host-name": "srl1",
                            "domain-name": "mock.local"
                        }
                    },
                    {
                        "name": "system_name",
                        "timestamp": 1760630823759449400,
                        "tags": {
                            "node-id": "srl2",
                            "source": "srl2:57401",
                            "subscription-name": "system_name"
                        },
                        "values": {
                            "host-name": "srl2",
                            "domain-name": "mock.dev"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);

        SystemNameEvent event1 = (SystemNameEvent) result[0];
        assertEquals("system_name", event1.getName());
        assertEquals(1760630823759449300L, event1.getTimestamp());
        assertEquals("srl1:57401", event1.getSource());
        assertEquals("srl1", event1.getNodeId());
        assertEquals("srl1", event1.getHostName());
        assertEquals("mock.local", event1.getDomainName());

        SystemNameEvent event2 = (SystemNameEvent) result[1];
        assertEquals("system_name", event2.getName());
        assertEquals(1760630823759449400L, event2.getTimestamp());
        assertEquals("srl2:57401", event2.getSource());
        assertEquals("srl2", event2.getNodeId());
        assertEquals("srl2", event2.getHostName());
        assertEquals("mock.dev", event2.getDomainName());
    }
}
