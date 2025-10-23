package com.github.kvn299.util;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

class DeserializationUtilTest {

    @Test
    void getLongValue_withLongValue_returnsLong() {
        Map<String, Object> map = new HashMap<>();
        map.put("counter", 123456789L);
        
        Long result = DeserializationUtil.getLongValue(map, "counter");
        
        assertEquals(123456789L, result);
    }

    @Test
    void getLongValue_withStringValue_returnsLong() {
        Map<String, Object> map = new HashMap<>();
        map.put("counter", "9876543210");
        
        Long result = DeserializationUtil.getLongValue(map, "counter");
        
        assertEquals(9876543210L, result);
    }

    @Test
    void getLongValue_withNullValue_returnsNull() {
        Map<String, Object> map = new HashMap<>();
        map.put("counter", null);
        
        Long result = DeserializationUtil.getLongValue(map, "counter");
        
        assertNull(result);
    }

    @Test
    void getLongValue_withMissingKey_returnsNull() {
        Map<String, Object> map = new HashMap<>();
        
        Long result = DeserializationUtil.getLongValue(map, "nonexistent");
        
        assertNull(result);
    }

    @Test
    void getIntegerValue_withIntegerValue_returnsInteger() {
        Map<String, Object> map = new HashMap<>();
        map.put("port", 8080);
        
        Integer result = DeserializationUtil.getIntegerValue(map, "port");
        
        assertEquals(8080, result);
    }

    @Test
    void getIntegerValue_withStringValue_returnsInteger() {
        Map<String, Object> map = new HashMap<>();
        map.put("port", "3000");
        
        Integer result = DeserializationUtil.getIntegerValue(map, "port");
        
        assertEquals(3000, result);
    }

    @Test
    void getIntegerValue_withNullValue_returnsNull() {
        Map<String, Object> map = new HashMap<>();
        map.put("port", null);
        
        Integer result = DeserializationUtil.getIntegerValue(map, "port");
        
        assertNull(result);
    }

    @Test
    void getIntegerValue_withMissingKey_returnsNull() {
        Map<String, Object> map = new HashMap<>();
        
        Integer result = DeserializationUtil.getIntegerValue(map, "nonexistent");
        
        assertNull(result);
    }

    @Test
    void getBooleanValue_withBooleanValue_returnsBoolean() {
        Map<String, Object> map = new HashMap<>();
        map.put("enabled", true);
        
        Boolean result = DeserializationUtil.getBooleanValue(map, "enabled");

        assertNotNull(result);
        assertTrue(result);
    }

    @Test
    void getBooleanValue_withStringValue_returnsBoolean() {
        Map<String, Object> map = new HashMap<>();
        map.put("enabled", "false");
        
        Boolean result = DeserializationUtil.getBooleanValue(map, "enabled");

        assertNotNull(result);
        assertFalse(result);
    }

    @Test
    void getBooleanValue_withNullValue_returnsNull() {
        Map<String, Object> map = new HashMap<>();
        map.put("enabled", null);
        
        Boolean result = DeserializationUtil.getBooleanValue(map, "enabled");

        assertNull(result);
    }

    @Test
    void getBooleanValue_withMissingKey_returnsNull() {
        Map<String, Object> map = new HashMap<>();
        
        Boolean result = DeserializationUtil.getBooleanValue(map, "nonexistent");
        
        assertNull(result);
    }
}
