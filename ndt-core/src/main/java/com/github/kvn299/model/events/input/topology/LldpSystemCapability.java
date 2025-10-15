package com.github.kvn299.model.events.input.topology;

import lombok.Getter;

import java.util.HashMap;
import java.util.Map;

@Getter
public enum LldpSystemCapability {

    // Other capability not specified
    OTHER("other"),

    // Repeater capability
    REPEATER("repeater"),

    // MAC bridge capability
    MAC_BRIDGE("mac-bridge"),

    // WLAN access point capability
    WLAN_ACCESS_POINT("wlan-access-point"),

    // Router
    ROUTER("router"),

    // Telephone capability
    TELEPHONE("telephone"),

    // DOCSIS cable device
    DOCSIS_CABLE_DEVICE("docsis-cable-device"),

    // Station only capability, for devices that implement only an end station capability, and for which none of the other capabilities apply
    STATION_ONLY("station-only"),

    // C-VLAN component of a VLAN Bridge
    C_VLAN("c-vlan"),

    // S-VLAN component of a VLAN Bridge
    S_VLAN("s-vlan"),

    // Two-port MAC Relay (TPMR) capability
    TWO_PORT_MAC_RELAY("two-port-mac-relay");

    private static final Map<String, LldpSystemCapability> VALUE_MAP = new HashMap<>();

    private final String value;

    static {
        for (LldpSystemCapability capability : LldpSystemCapability.values()) {
            VALUE_MAP.put(capability.value, capability);
        }
    }

    LldpSystemCapability(String value) {
        this.value = value;
    }

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static LldpSystemCapability fromValue(String value) {
        if (value == null) {
            return null;
        }
        LldpSystemCapability result = VALUE_MAP.get(value);
        if (result == null) {
            throw new IllegalArgumentException("Unknown LldpSystemCapability value: " + value);
        }
        return result;
    }

    @Override
    public String toString() {
        return value;
    }
}
