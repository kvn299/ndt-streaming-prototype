package com.github.kvn299.serialization;

import com.github.kvn299.model.events.input.GnmiEvent;
import org.apache.flink.api.common.serialization.DeserializationSchema;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.shaded.jackson2.com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.io.Serial;

/**
 * Custom deserialization schema that handles Kafka messages containing arrays of GnmiEvent objects.
 * Each Kafka message contains a JSON array of events that gets deserialized into a GnmiEvent array.
 * This is needed because gNMIc produces JSON arrays, but Flink's JsonDeserializationSchema expects single objects.
 */
public class GnmiEventArrayDeserializationSchema implements DeserializationSchema<GnmiEvent[]> {

    @Serial
    private static final long serialVersionUID = 1L;

    private transient ObjectMapper objectMapper;
    
    // Initializes the ObjectMapper when the operator starts on task managers
    @Override
    public void open(InitializationContext context) {
        this.objectMapper = new ObjectMapper();
    }
    
    // Deserializes Kafka message bytes (JSON array) into GnmiEvent[] objects
    @Override
    public GnmiEvent[] deserialize(byte[] message) throws IOException {
        if (message == null || message.length == 0) {
            return new GnmiEvent[0];
        }
        try {
            return objectMapper.readValue(message, GnmiEvent[].class);
        } catch (Exception e) {
            String messageContent = new String(message);
            throw new IOException("Failed to deserialize GnmiEvent array. Message content: " + messageContent, e);
        }
    }
    
    // Always returns false since the streams are unbound
    @Override
    public boolean isEndOfStream(GnmiEvent[] nextElement) {
        return false;
    }
    
    // Provides Flink with type information about the deserialized GnmiEvent[] data
    @Override
    public TypeInformation<GnmiEvent[]> getProducedType() {
        return TypeInformation.of(GnmiEvent[].class);
    }
}
