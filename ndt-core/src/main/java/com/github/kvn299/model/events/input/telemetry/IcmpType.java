package com.github.kvn299.model.events.input.telemetry;

import lombok.Getter;

import java.util.HashMap;
import java.util.Map;

// Enum representing ICMP message types as defined in the Nokia YANG Model, see: https://yang.srlinux.dev
@Getter
public enum IcmpType {
    DEST_UNREACHABLE("dest-unreachable"),
    ECHO("echo"),
    ECHO_REPLY("echo-reply"),
    PARAM_PROBLEM("param-problem"),
    REDIRECT("redirect"),
    RTR_ADVERTISEMENT("rtr-advertisement"),
    RTR_SELECTION("rtr-selection"),
    TIME_EXCEEDED("time-exceeded"),
    TIMESTAMP("timestamp"),
    TIMESTAMP_REPLY("timestamp-reply");

    private static final Map<String, IcmpType> VALUE_MAP = new HashMap<>();

    private final String value;

    static {
        for (IcmpType type : IcmpType.values()) {
            VALUE_MAP.put(type.value, type);
        }
    }

    IcmpType(String value) {
        this.value = value;
    }

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static IcmpType fromValue(String value) {
        if (value == null) {
            return null;
        }
        IcmpType result = VALUE_MAP.get(value);
        if (result == null) {
            throw new IllegalArgumentException("Unknown IcmpType value: " + value);
        }
        return result;
    }

    @Override
    public String toString() {
        return value;
    }
}
