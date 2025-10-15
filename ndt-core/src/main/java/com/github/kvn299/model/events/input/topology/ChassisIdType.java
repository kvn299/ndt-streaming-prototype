package com.github.kvn299.model.events.input.topology;

import lombok.Getter;

@Getter
public enum ChassisIdType {
    // Chassis identifier based on the value of entPhysicalAlias object defined in IETF RFC 2737
    CHASSIS_COMPONENT,

    // Chassis identifier based on the value of ifAlias object defined in IETF RFC 2863
    INTERFACE_ALIAS,

    // Chassis identifier based on the value of entPhysicalAlias object defined in IETF RFC 2737 for a port or backplane component
    PORT_COMPONENT,

    // Chassis identifier based on the value of a unicast source address (encoded in network byte order and IEEE 802.3 canonical bit order), of a port on the containing chassis as defined in IEEE Std 802-2001
    MAC_ADDRESS,

    // Chassis identifier based on a network address; encoded address composed of an IANA AddressFamilyNumbers octet followed by the network address value
    NETWORK_ADDRESS,

    // Chassis identifier based on the name of the interface, e.g., the value of ifName object defined in IETF RFC 2863
    INTERFACE_NAME,

    // Chassis identifier based on a locally defined value
    LOCAL;

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static ChassisIdType fromValue(String value) {
        if (value == null) {
            return null;
        }
        try {
            return ChassisIdType.valueOf(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown ChassisIdType value: " + value);
        }
    }

    @Override
    public String toString() {
        return name();
    }
}
