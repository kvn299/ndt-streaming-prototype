package com.github.kvn299.model.events.input.topology;

import lombok.Getter;

@Getter
public enum PortIdType {
    // Chassis identifier based on the value of ifAlias object defined in IETF RFC 2863
    INTERFACE_ALIAS,

    // Port identifier based on the value of entPhysicalAlias object defined in IETF RFC 2737 for a port component
    PORT_COMPONENT,

    // Port identifier based on the value of a unicast source address (encoded in network byte order and IEEE 802.3 canonical bit order) associated with a port
    MAC_ADDRESS,

    // Port identifier based on a network address, associated with a particular port
    NETWORK_ADDRESS,

    // Port identifier based on the name of the interface, e.g., the value of ifName object defined in IETF RFC 2863
    INTERFACE_NAME,

    // Port identifier based on the circuit id in the DHCP relay agent information option as defined in IETF RFC 3046
    AGENT_CIRCUIT_ID,

    // Port identifier based on a locally defined alphanumeric string
    LOCAL;

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static PortIdType fromValue(String value) {
        if (value == null) {
            return null;
        }
        try {
            return PortIdType.valueOf(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown PortIdType value: " + value);
        }
    }

    @Override
    public String toString() {
        return name();
    }
}
