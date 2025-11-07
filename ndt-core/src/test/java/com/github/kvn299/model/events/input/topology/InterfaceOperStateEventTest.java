package com.github.kvn299.model.events.input.topology;

import com.github.kvn299.model.common.enums.OperState;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class InterfaceOperStateEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoInterfaceOperStateEvent_whenInputIsValid() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_oper_state",
                        "timestamp": 1760630823432277639,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl2",
                            "source": "srl2:57401",
                            "subscription-name": "interface_oper_state"
                        },
                        "values": {
                            "oper-state": "up"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(InterfaceOperStateEvent.class, result[0]);

        InterfaceOperStateEvent event = (InterfaceOperStateEvent) result[0];
        assertEquals("interface_oper_state", event.getName());
        assertEquals(1760630823432277639L, event.getTimestamp());
        assertEquals("srl2:57401", event.getSource());
        assertEquals("srl2", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(OperState.UP, event.getOperState());
    }

    @Test
    void shouldDeserializeIntoInterfaceOperStateEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_oper_state",
                        "timestamp": 1760630823432277639,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_oper_state"
                        },
                        "values": {
                            "oper-state": "up"
                        }
                    },
                    {
                        "name": "interface_oper_state",
                        "timestamp": 1760630823432277640,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_oper_state"
                        },
                        "values": {
                            "oper-state": "down"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(InterfaceOperStateEvent.class, result[0]);
        assertInstanceOf(InterfaceOperStateEvent.class, result[1]);

        InterfaceOperStateEvent event1 = (InterfaceOperStateEvent) result[0];
        assertEquals("ethernet-1/1", event1.getInterfaceName());
        assertEquals(OperState.UP, event1.getOperState());

        InterfaceOperStateEvent event2 = (InterfaceOperStateEvent) result[1];
        assertEquals("ethernet-1/2", event2.getInterfaceName());
        assertEquals(OperState.DOWN, event2.getOperState());
    }

    @Test
    void shouldThrowException_whenOperStateIsInvalid() {
        String json = """
                [
                    {
                        "name": "interface_oper_state",
                        "timestamp": 1760630823432277639,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subscription-name": "interface_oper_state"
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
