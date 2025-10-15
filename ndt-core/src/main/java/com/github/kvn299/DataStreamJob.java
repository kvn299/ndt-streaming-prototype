package com.github.kvn299;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

public class DataStreamJob {

    public static void main(String[] args) throws Exception {
        // Sets up the execution environment, which is the main entry point to building Flink applications
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        KafkaSource<GnmiEvent[]> kafkaTelemetrySource = KafkaSource.<GnmiEvent[]>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("gnmi_telemetry")
                .setGroupId("flink-gnmi-telemetry-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new GnmiEventArrayDeserializationSchema())
                .build();

        DataStream<GnmiEvent[]> eventArrays = env.fromSource(
                kafkaTelemetrySource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Source"
        );

        // Flatten the arrays of events into individual events
        DataStream<GnmiEvent> events = eventArrays.flatMap((FlatMapFunction<GnmiEvent[], GnmiEvent>) (eventArray, out) -> {
            // Emit each event from the array individually
            for (GnmiEvent event : eventArray) {
                out.collect(event);
            }
        });

        // Test
        events.map(event -> {
            System.out.println("=== Deserialized Event ===");
            System.out.println("Type: " + event.getClass().getSimpleName());
            System.out.println("Name: " + event.getName());
            System.out.println("Timestamp: " + event.getTimestamp());
            System.out.println("Deletes: " + (event.getDeletes() != null ? String.join(",", event.getDeletes()) : "null"));
            System.out.println("Unmapped fields count: " + event.getUnmappedFields().size());
            System.out.println("========================\n");
            return event;
        });

        // Execute program, beginning computation
        env.execute("Flink Java API Skeleton");
    }
}
