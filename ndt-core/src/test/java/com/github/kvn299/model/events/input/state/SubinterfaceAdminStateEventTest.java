package com.github.kvn299.model.events.input.state;

import com.github.kvn299.model.common.enums.AdminState;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;

import static org.junit.jupiter.api.Assertions.*;

class SubinterfaceAdminStateEventTest {

    private GnmiEventArrayDeserializationSchema schema;

    @BeforeEach
    void setUp() {
        schema = new GnmiEventArrayDeserializationSchema();
        schema.open(null);
    }

    @Test
    void shouldDeserializeIntoSubinterfaceAdminStateEvents_whenAdminStateIsEnable() throws IOException {
        String json = """
                [
                    {
                        "name": "subinterface_admin_state",
                        "timestamp": 1760630823896260900,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_admin_state"
                        },
                        "values": {
                            "admin-state": "enable"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(1, result.length);
        assertInstanceOf(SubinterfaceAdminStateEvent.class, result[0]);

        SubinterfaceAdminStateEvent event = (SubinterfaceAdminStateEvent) result[0];
        assertEquals("subinterface_admin_state", event.getName());
        assertEquals(1760630823896260900L, event.getTimestamp());
        assertEquals("srl3:57401", event.getSource());
        assertEquals("srl3", event.getNodeId());
        assertEquals("ethernet-1/1", event.getInterfaceName());
        assertEquals(0, event.getSubinterfaceIndex());
        assertEquals(AdminState.ENABLE, event.getAdminState());
    }

    @Test
    void shouldDeserializeIntoSubinterfaceAdminStateEvents_whenArrayContainsMultiple() throws IOException {
        String json = """
                [
                    {
                        "name": "subinterface_admin_state",
                        "timestamp": 1760630823461042000,
                        "tags": {
                            "interface_name": "ethernet-1/2",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_admin_state"
                        },
                        "values": {
                            "admin-state": "enable"
                        }
                    },
                    {
                        "name": "subinterface_admin_state",
                        "timestamp": 1760630823461042000,
                        "tags": {
                            "interface_name": "ethernet-1/3",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_admin_state"
                        },
                        "values": {
                            "admin-state": "disable"
                        }
                    },
                    {
                        "name": "subinterface_admin_state",
                        "timestamp": 1760630823461042000,
                        "tags": {
                            "interface_name": "mgmt0",
                            "node-id": "srl1",
                            "source": "srl1:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_admin_state"
                        },
                        "values": {
                            "admin-state": "enable"
                        }
                    }
                ]
                """;

        GnmiEvent[] result = schema.deserialize(json.getBytes());

        assertEquals(3, result.length);
        assertInstanceOf(SubinterfaceAdminStateEvent.class, result[0]);
        assertInstanceOf(SubinterfaceAdminStateEvent.class, result[1]);
        assertInstanceOf(SubinterfaceAdminStateEvent.class, result[2]);

        SubinterfaceAdminStateEvent event1 = (SubinterfaceAdminStateEvent) result[0];
        assertEquals("ethernet-1/2", event1.getInterfaceName());
        assertEquals(0, event1.getSubinterfaceIndex());
        assertEquals(AdminState.ENABLE, event1.getAdminState());

        SubinterfaceAdminStateEvent event2 = (SubinterfaceAdminStateEvent) result[1];
        assertEquals("ethernet-1/3", event2.getInterfaceName());
        assertEquals(0, event2.getSubinterfaceIndex());
        assertEquals(AdminState.DISABLE, event2.getAdminState());

        SubinterfaceAdminStateEvent event3 = (SubinterfaceAdminStateEvent) result[2];
        assertEquals("mgmt0", event3.getInterfaceName());
        assertEquals(0, event3.getSubinterfaceIndex());
        assertEquals(AdminState.ENABLE, event3.getAdminState());
    }

    @Test
    void shouldThrowException_whenAdminStateValueIsInvalid() {
        String json = """
                [
                    {
                        "name": "subinterface_admin_state",
                        "timestamp": 1760630823896260900,
                        "tags": {
                            "interface_name": "ethernet-1/1",
                            "node-id": "srl3",
                            "source": "srl3:57401",
                            "subinterface_index": "0",
                            "subscription-name": "subinterface_admin_state"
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
