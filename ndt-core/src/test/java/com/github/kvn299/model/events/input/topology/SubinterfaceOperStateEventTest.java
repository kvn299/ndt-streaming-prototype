package com.github.kvn299.model.events.input.topology;

import com.github.kvn299.model.common.enums.OperState;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class SubinterfaceOperStateEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoSubinterfaceOperStateEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "subinterface_oper_state",
                        "timestamp": 1760630823415405026,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_oper_state"
                        },
                        "values": {
                            "oper-state": "up"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(SubinterfaceOperStateEvent.class, result[0]);

        SubinterfaceOperStateEvent event = (SubinterfaceOperStateEvent) result[0];
        assertEquals("subinterface_oper_state", event.getName());
        assertEquals(1760630823415405026L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(0, event.getSubinterfaceIndex());
        assertEquals(OperState.UP, event.getOperState());
    }

    @Test
    void shouldDeserializeIntoSubinterfaceOperStateEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "subinterface_oper_state",
                        "timestamp": 1760630823415405026,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_oper_state"
                        },
                        "values": {
                            "oper-state": "up"
                        }
                    },
                    {
                        "name": "subinterface_oper_state",
                        "timestamp": 1760630823415405027,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "5",
                            "subscription-name": "subinterface_oper_state"
                        },
                        "values": {
                            "oper-state": "down"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(SubinterfaceOperStateEvent.class, result[0]);
        assertInstanceOf(SubinterfaceOperStateEvent.class, result[1]);

        SubinterfaceOperStateEvent event1 = (SubinterfaceOperStateEvent) result[0];
        assertEquals("ethernet-1/1", event1.getInterfaceName());
        assertEquals(0, event1.getSubinterfaceIndex());
        assertEquals(OperState.UP, event1.getOperState());

        SubinterfaceOperStateEvent event2 = (SubinterfaceOperStateEvent) result[1];
        assertEquals("ethernet-1/2", event2.getInterfaceName());
        assertEquals(5, event2.getSubinterfaceIndex());
        assertEquals(OperState.DOWN, event2.getOperState());
    }

    @Test
    void shouldThrowException_whenOperStateIsInvalid() {
        String json = """
                [
                    {
                        "name": "subinterface_oper_state",
                        "timestamp": 1760630823415405026,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_oper_state"
                        },
                        "values": {
                            "oper-state": "invalid-state"
                        }
                    }
                ]
                """;

        assertThrows(IOException.class, () -> schema.deserialize(json.getBytes()));
    }
}
