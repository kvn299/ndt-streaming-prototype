package com.github.kvn299.model.events.input.topology;

import lombok.Getter;

import java.util.HashMap;
import java.util.Map;

@Getter
public enum OperState {
    DOWN("down"),
    TESTING("testing"),
    UP("up");

    private static final Map<String, OperState> VALUE_MAP = new HashMap<>();

    private final String value;

    static {
        for (OperState state : OperState.values()) {
            VALUE_MAP.put(state.value, state);
        }
    }

    OperState(String value) {
        this.value = value;
    }

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static OperState fromValue(String value) {
        if (value == null) {
            return null;
        }
        OperState result = VALUE_MAP.get(value);
        if (result == null) {
            throw new IllegalArgumentException("Unknown OperState value: " + value);
        }
        return result;
    }

    @Override
    public String toString() {
        return value;
    }
}
