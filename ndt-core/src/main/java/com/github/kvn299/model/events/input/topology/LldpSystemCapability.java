package com.github.kvn299.model.events.input.topology;

public enum LldpSystemCapability {

    // Other capability not specified
    OTHER,

    // Repeater capability
    REPEATER,

    // MAC bridge capability
    MAC_BRIDGE,

    // WLAN access point capability
    WLAN_ACCESS_POINT,

    // Router
    ROUTER,

    // Telephone capability
    TELEPHONE,

    // DOCSIS cable device
    DOCSIS_CABLE_DEVICE,

    // Station only capability, for devices that implement only an end station capability, and for which none of the other capabilities apply
    STATION_ONLY,

    // C-VLAN component of a VLAN Bridge
    C_VLAN,

    // S-VLAN component of a VLAN Bridge
    S_VLAN,

    // Two-port MAC Relay (TPMR) capability
    TWO_PORT_MAC_RELAY;

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static LldpSystemCapability fromValue(String value) {
        if (value == null) {
            return null;
        }
        try {
            return LldpSystemCapability.valueOf(value);
        } catch (IllegalArgumentException e) {
            throw new IllegalArgumentException("Unknown LldpSystemCapability value: " + value);
        }
    }
}
