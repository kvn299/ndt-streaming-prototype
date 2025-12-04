package com.github.kvn299.model.events.input.telemetry;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

class InterfaceTrafficRateEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoInterfaceTrafficRateEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_traffic_rate",
                        "timestamp": 1760630823670083000,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_traffic_rate"
                        },
                        "values": {
                            "in-bps": "1234567890",
                            "out-bps": "9876543210"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(InterfaceTrafficRateEvent.class, result[0]);

        InterfaceTrafficRateEvent event = (InterfaceTrafficRateEvent) result[0];
        assertEquals("interface_traffic_rate", event.getName());
        assertEquals(1760630823670083000L, event.getTimestamp());
        assertEquals("srl1:57401", event.getSource());
        assertEquals("srl1", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(1234567890L, event.getInBps());
        assertEquals(9876543210L, event.getOutBps());
    }

    @Test
    void shouldDeserializeIntoInterfaceTrafficRateEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_traffic_rate",
                        "timestamp": 1760630823670083000,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_traffic_rate"
                        },
                        "values": {
                            "in-bps": "1000000000",
                            "out-bps": "500000000"
                        }
                    },
                    {
                        "name": "interface_traffic_rate",
                        "timestamp": 1760630823670447386,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_traffic_rate"
                        },
                        "values": {
                            "in-bps": "2000000000",
                            "out-bps": "1500000000"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(InterfaceTrafficRateEvent.class, result[0]);
        assertInstanceOf(InterfaceTrafficRateEvent.class, result[1]);

        InterfaceTrafficRateEvent event1 = (InterfaceTrafficRateEvent) result[0];
        assertEquals("ethernet-1/1", event1.getInterfaceName());
        assertEquals(1_000_000_000L, event1.getInBps());
        assertEquals(500_000_000L, event1.getOutBps());

        InterfaceTrafficRateEvent event2 = (InterfaceTrafficRateEvent) result[1];
        assertEquals("ethernet-1/2", event2.getInterfaceName());
        assertEquals(2_000_000_000L, event2.getInBps());
        assertEquals(1_500_000_000L, event2.getOutBps());
    }
}
