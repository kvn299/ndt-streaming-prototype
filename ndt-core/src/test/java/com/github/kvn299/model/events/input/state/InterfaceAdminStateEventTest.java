package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.common.enums.AdminState;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class InterfaceAdminStateEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoInterfaceAdminStateEvents_whenAdminStateIsEnable() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_admin_state",
                        "timestamp": 1760630823670083000,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "interface_admin_state"
                        },
                        "values": {
                            "admin-state": "enable"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(InterfaceAdminStateEvent.class, result[0]);

        InterfaceAdminStateEvent event = (InterfaceAdminStateEvent) result[0];
        assertEquals("interface_admin_state", event.getName());
        assertEquals(1760630823670083000L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(AdminState.ENABLE, event.getAdminState());
    }

    @Test
    void shouldDeserializeIntoInterfaceAdminStateEvents_whenAdminStateIsDisable() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_admin_state",
                        "timestamp": 1760630823670686500,
                        "tags": {
                            "interface_name": "ethernet-1/17",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "interface_admin_state"
                        },
                        "values": {
                            "admin-state": "disable"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(InterfaceAdminStateEvent.class, result[0]);

        InterfaceAdminStateEvent event = (InterfaceAdminStateEvent) result[0];
        assertEquals("interface_admin_state", event.getName());
        assertEquals("ethernet-1/17", event.getInterfaceName());
        assertEquals(AdminState.DISABLE, event.getAdminState());
    }

    @Test
    void shouldDeserializeIntoInterfaceAdminStateEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "interface_admin_state",
                        "timestamp": 1760630823670434000,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "interface_admin_state"
                        },
                        "values": {
                            "admin-state": "enable"
                        }
                    },
                    {
                        "name": "interface_admin_state",
                        "timestamp": 1760630823670434000,
                        "tags": {
                            "interface_name": "ethernet-1/3",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "interface_admin_state"
                        },
                        "values": {
                            "admin-state": "disable"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(2, result.length);
        assertInstanceOf(InterfaceAdminStateEvent.class, result[0]);
        assertInstanceOf(InterfaceAdminStateEvent.class, result[1]);

        InterfaceAdminStateEvent event1 = (InterfaceAdminStateEvent) result[0];
        assertEquals("ethernet-1/2", event1.getInterfaceName());
        assertEquals(AdminState.ENABLE, event1.getAdminState());

        InterfaceAdminStateEvent event2 = (InterfaceAdminStateEvent) result[1];
        assertEquals("ethernet-1/3", event2.getInterfaceName());
        assertEquals(AdminState.DISABLE, event2.getAdminState());
    }

    @Test
    void shouldThrowException_whenAdminStateValueIsInvalid() {
        String json = """
                [
                    {
                        "name": "interface_admin_state",
                        "timestamp": 1760630823670083000,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subscription-name": "interface_admin_state"
                        },
                        "values": {
                            "admin-state": "invalid"
                        }
                    }
                ]
                """;

        assertThrows(IOException.class, () -> schema.deserialize(json.getBytes()));
    }
}
