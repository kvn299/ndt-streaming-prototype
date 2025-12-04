package com.github.kvn299.model.common.enums;

import lombok.Getter;

import java.util.HashMap;
import java.util.Map;

// Enum representing port-speed as defined in the Nokia SR Linux YANG Model
// Path: /interface[name=*]/ethernet/port-speed
@Getter
public enum PortSpeed {
    SPEED_10M("10M", 10_000_000L),
    SPEED_100M("100M", 100_000_000L),
    SPEED_1G("1G", 1_000_000_000L),
    SPEED_2_5G("2.5G", 2_500_000_000L),
    SPEED_5G("5G", 5_000_000_000L),
    SPEED_10G("10G", 10_000_000_000L),
    SPEED_25G("25G", 25_000_000_000L),
    SPEED_40G("40G", 40_000_000_000L),
    SPEED_50G("50G", 50_000_000_000L),
    SPEED_100G("100G", 100_000_000_000L),
    SPEED_200G("200G", 200_000_000_000L),
    SPEED_400G("400G", 400_000_000_000L),
    SPEED_800G("800G", 800_000_000_000L),
    SPEED_1T("1T", 1_000_000_000_000L);

    private static final Map<String, PortSpeed> VALUE_MAP = new HashMap<>();

    private final String value;
    private final long bitsPerSecond;

    static {
        for (PortSpeed speed : PortSpeed.values()) {
            VALUE_MAP.put(speed.value, speed);
        }
    }

    PortSpeed(String value, long bitsPerSecond) {
        this.value = value;
        this.bitsPerSecond = bitsPerSecond;
    }

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static PortSpeed fromValue(String value) {
        if (value == null) {
            return null;
        }
        PortSpeed result = VALUE_MAP.get(value);
        if (result == null) {
            throw new IllegalArgumentException("Unknown PortSpeed value: " + value);
        }
        return result;
    }

    @Override
    public String toString() {
        return value;
    }
}
