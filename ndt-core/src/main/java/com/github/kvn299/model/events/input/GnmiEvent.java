package com.github.kvn299.model.events.input;

import com.github.kvn299.model.events.input.telemetry.IcmpStatsEvent;
import com.github.kvn299.model.events.input.telemetry.PlatformCpuEvent;
import com.github.kvn299.model.events.input.telemetry.PlatformMemoryEvent;
import com.github.kvn299.model.events.input.telemetry.SubinterfaceStatsEvent;
import lombok.Getter;
import lombok.Setter;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.annotation.*;

import java.util.HashMap;
import java.util.Map;

/**
 * Base class for all gNMI events
 * Uses Jackson polymorphic deserialization based on field "name"
 * Uses "Object" to support different kinds of JSON encodings
 */
@JsonTypeInfo(
        use = JsonTypeInfo.Id.NAME,
        include = JsonTypeInfo.As.EXISTING_PROPERTY,
        property = "name",
        visible = true
)
@JsonSubTypes({
        // Telemetry events
        @JsonSubTypes.Type(value = SubinterfaceStatsEvent.class, name = "subinterface_stats"),
        @JsonSubTypes.Type(value = IcmpStatsEvent.class, name = "icmp_stats"),
        @JsonSubTypes.Type(value = PlatformMemoryEvent.class, name = "platform_memory"),
        @JsonSubTypes.Type(value = PlatformCpuEvent.class, name = "platform_cpu"),
})
@JsonIgnoreProperties(ignoreUnknown = true)
@Getter
@Setter
public abstract class GnmiEvent {
    // Note on counter64/Long:
    // SR Linux YANG models use counter64 (unsigned 64-bit), but Java long/Long (signed 64-bit) is used here
    // Theoretically BigInteger would be correct, but Long is pragmatic because:
    // - Overflow is practically impossible for network counters
    // - Flink's serializers handle Long natively
    // - Industry standard (Prometheus, InfluxDB, etc.) use signed 64-bit integers
    // - Delta calculations (for rates) work within Long range

    protected String name; // string
    protected long timestamp; // counter64
    protected String[] deletes; // string
    protected String source; // string

    // Map to store all fields that are not explicitly mapped, else they're lost because of ignoreUnknown
    @JsonIgnore
    private Map<String, Object> unmappedFields = new HashMap<>();

    @JsonAnySetter
    public void add(String key, Object value) {
        unmappedFields.put(key, value);
    }

    @JsonProperty("tags")
    protected void unpackTags(Map<String, Object> tags) {
        if (tags == null) {
            return;
        }

        // Extract common source fields
        this.source = (String) tags.get("source");

        // Call method for subclass-specific tags
        unpackSpecificTags(tags);
    }

    // Subclasses implement their specific tag extraction
    protected abstract void unpackSpecificTags(Map<String, Object> tags);

    protected abstract void unpackValues(Map<String, Object> values);

    // Helper methods for extracting typed values from maps
    // Values are converted to String first via toString() to handle different JSON types (String, Number, Boolean)
    // This provides a uniform way of converting regardless of how gNMI sends the JSON (since JSON_IETF encoding can't be used as of right now - see gnmic.yml)

    // Extract Long from value in map
    // Returns null if key missing or value is null
    protected Long getLongValue(Map<String, Object> values, String key) {
        Object value = values.get(key);
        return value != null ? Long.valueOf(value.toString()) : null;
    }

    // Extract Integer from value in map
    // Returns null if key missing or value is null
    protected Integer getIntegerValue(Map<String, Object> values, String key) {
        Object value = values.get(key);
        return value != null ? Integer.valueOf(value.toString()) : null;
    }

    // Extract Boolean from value in map
    // Returns null if key missing or value is null
    protected Boolean getBooleanValue(Map<String, Object> values, String key) {
        Object value = values.get(key);
        return value != null ? Boolean.valueOf(value.toString()) : null;
    }
}
