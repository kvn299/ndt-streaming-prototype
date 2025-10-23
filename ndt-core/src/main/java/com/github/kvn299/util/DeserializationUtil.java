package com.github.kvn299.util;

import java.util.Map;

/**
 * Utility class for extracting typed values from maps during deserialization.
 * Helper methods for extracting typed values from maps.
 * Values are converted to String first via toString() to handle different JSON types (String, Number, Boolean).
 * This provides a uniform way of converting regardless of how gNMI sends the JSON (since JSON_IETF encoding with event formatting was not possible at first).
 */
public final class DeserializationUtil {

    // Extract Long from value in map.
    // Returns null if key missing or value is null.
    public static Long getLongValue(Map<String, Object> values, String key) {
        Object value = values.get(key);
        return value != null ? Long.valueOf(value.toString()) : null;
    }

    // Extract Integer from value in map.
    // Returns null if key missing or value is null.
    public static Integer getIntegerValue(Map<String, Object> values, String key) {
        Object value = values.get(key);
        return value != null ? Integer.valueOf(value.toString()) : null;
    }

    // Extract Boolean from value in map.
    // Returns null if key missing or value is null.
    public static Boolean getBooleanValue(Map<String, Object> values, String key) {
        Object value = values.get(key);
        return value != null ? Boolean.valueOf(value.toString()) : null;
    }
}
