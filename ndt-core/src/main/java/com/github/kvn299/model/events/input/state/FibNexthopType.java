package com.github.kvn299.model.events.input.state;

import lombok.Getter;

import java.util.HashMap;
import java.util.Map;

@Getter
public enum FibNexthopType {

    // Next-hop will cause matching packets to be delivered to the CPM
    EXTRACT("extract"),

    // Next-hop was resolved by a local route - i.e. it is an address on a connected subnet
    DIRECT("direct"),

    // Next-hop will cause matching packets to be dropped without ICMP generation
    DISCARD("discard"),

    // Next-hop will cause matching packets to be dropped with ICMP generation
    REJECT("reject"),

    // Next-hop was resolved by a non-local route - i.e. it is not an address on a connected subnet
    INDIRECT("indirect"),

    // An MPLS label will be pushed when forwarding to this next-hop
    MPLS("mpls"),

    // Next-hop is a tunnel
    TUNNEL("tunnel"),

    // Next-hop will cause matching subnet-broadcast packets to be delivered to the control plane
    BROADCAST("broadcast"),

    // Next-hop will redirect to another network-instance
    REDIRECT("redirect"),

    // Next-hop is associated with an outbound interface plus MAC address
    INTERFACE_WITH_MAC("interface-with-mac");

    private static final Map<String, FibNexthopType> VALUE_MAP = new HashMap<>();

    private final String value;

    static {
        for (FibNexthopType type : FibNexthopType.values()) {
            VALUE_MAP.put(type.value, type);
        }
    }

    FibNexthopType(String value) {
        this.value = value;
    }

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static FibNexthopType fromValue(String value) {
        if (value == null) {
            return null;
        }
        FibNexthopType result = VALUE_MAP.get(value);
        if (result == null) {
            throw new IllegalArgumentException("Unknown FibNexthopType value: " + value);
        }
        return result;
    }

    @Override
    public String toString() {
        return value;
    }
}
