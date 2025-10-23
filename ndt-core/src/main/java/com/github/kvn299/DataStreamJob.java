package com.github.kvn299;

import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

public class DataStreamJob {

    private static final Logger LOG = LoggerFactory.getLogger(DataStreamJob.class);

    public static void main(String[] args) throws Exception {
        // Sets up the execution environment, which is the main entry point to building Flink applications
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.enableCheckpointing(10000);

        KafkaSource<GnmiEvent[]> kafkaTelemetrySource = KafkaSource.<GnmiEvent[]>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("gnmi_telemetry")
                .setGroupId("flink-gnmi-telemetry-consumer")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new GnmiEventArrayDeserializationSchema())
                .build();

        KafkaSource<GnmiEvent[]> kafkaStateSource = KafkaSource.<GnmiEvent[]>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("gnmi_state")
                .setGroupId("flink-gnmi-state-consumer")
                .setStartingOffsets(OffsetsInitializer.committedOffsets(OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new GnmiEventArrayDeserializationSchema())
                .build();

        KafkaSource<GnmiEvent[]> kafkaTopologySource = KafkaSource.<GnmiEvent[]>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("gnmi_topology")
                .setGroupId("flink-gnmi-topology-consumer")
                .setStartingOffsets(OffsetsInitializer.committedOffsets((OffsetResetStrategy.LATEST)))
                .setValueOnlyDeserializer(new GnmiEventArrayDeserializationSchema())
                .build();

        DataStream<GnmiEvent[]> telemetryEventArrays = env.fromSource(
                kafkaTelemetrySource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Telemetry Source"
        );

        DataStream<GnmiEvent[]> stateEventArrays = env.fromSource(
                kafkaStateSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka State Source"
        );

        DataStream<GnmiEvent[]> topologyEventArrays = env.fromSource(
                kafkaTopologySource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Topology Source"
        );

        // Flatten the arrays of events into individual events
        DataStream<GnmiEvent> telemetryEvents = telemetryEventArrays.flatMap(new FlatMapFunction<GnmiEvent[], GnmiEvent>() {
            @Override
            public void flatMap(GnmiEvent[] eventArray, Collector<GnmiEvent> out) {
                for (GnmiEvent event : eventArray) {
                    out.collect(event);
                }
            }
        });

        DataStream<GnmiEvent> stateEvents = stateEventArrays.flatMap(new FlatMapFunction<GnmiEvent[], GnmiEvent>() {
            @Override
            public void flatMap(GnmiEvent[] eventArray, Collector<GnmiEvent> out) {
                for (GnmiEvent event : eventArray) {
                    out.collect(event);
                }
            }
        });

        DataStream<GnmiEvent> topologyEvents = topologyEventArrays.flatMap(new FlatMapFunction<GnmiEvent[], GnmiEvent>() {
            @Override
            public void flatMap(GnmiEvent[] eventArray, Collector<GnmiEvent> out) {
                for (GnmiEvent event : eventArray) {
                    out.collect(event);
                }
            }
        });

        // Test
        telemetryEvents.map(event -> {
            LOG.info("=== Deserialized Telemetry Event ===");
            LOG.info("Type: {}", event.getClass().getSimpleName());
            LOG.info("Name: {}", event.getName());
            LOG.info("Timestamp: {}", event.getTimestamp());
            LOG.info("Deletes: {}", event.getDeletes() != null ? String.join(",", event.getDeletes()) : "null");
            LOG.info("Unmapped fields count: {}", event.getUnmappedFields().size());
            LOG.info("========================");
            return event;
        });

        stateEvents.map(event -> {
            LOG.info("=== Deserialized State Event ===");
            LOG.info("Type: {}", event.getClass().getSimpleName());
            LOG.info("Name: {}", event.getName());
            LOG.info("Timestamp: {}", event.getTimestamp());
            LOG.info("Deletes: {}", event.getDeletes() != null ? String.join(",", event.getDeletes()) : "null");
            LOG.info("Unmapped fields count: {}", event.getUnmappedFields().size());
            LOG.info("========================");
            return event;
        });

        topologyEvents.map(event -> {
            LOG.info("=== Deserialized Topology Event ===");
            LOG.info("Type: {}", event.getClass().getSimpleName());
            LOG.info("Name: {}", event.getName());
            LOG.info("Timestamp: {}", event.getTimestamp());
            LOG.info("Deletes: {}", event.getDeletes() != null ? String.join(",", event.getDeletes()) : "null");
            LOG.info("Unmapped fields count: {}", event.getUnmappedFields().size());
            LOG.info("========================");
            return event;
        });

        // Execute program, beginning computation
        env.execute("Flink Java API Skeleton");
    }
}
