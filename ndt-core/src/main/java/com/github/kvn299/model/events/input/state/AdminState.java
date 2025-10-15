package com.github.kvn299.model.events.input.state;

import lombok.Getter;

import java.util.HashMap;
import java.util.Map;

// Enum representing admin-state as defined in the Nokia YANG Model (https://yang.srlinux.dev)
@Getter
public enum AdminState {
    ENABLE("enable"),
    DISABLE("disable");

    private static final Map<String, AdminState> VALUE_MAP = new HashMap<>();

    private final String value;

    static {
        for (AdminState state : AdminState.values()) {
            VALUE_MAP.put(state.value, state);
        }
    }

    AdminState(String value) {
        this.value = value;
    }

    // Parse from value, returns null if input is null, throws IllegalArgumentException if value doesn't match any known type
    public static AdminState fromValue(String value) {
        if (value == null) {
            return null;
        }
        AdminState result = VALUE_MAP.get(value);
        if (result == null) {
            throw new IllegalArgumentException("Unknown AdminState value: " + value);
        }
        return result;
    }

    @Override
    public String toString() {
        return value;
    }
}
