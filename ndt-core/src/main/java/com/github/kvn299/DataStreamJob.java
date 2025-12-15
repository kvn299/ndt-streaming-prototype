package com.github.kvn299;

import com.github.kvn299.functions.DeviceTwinProcessFunction;
import com.github.kvn299.functions.TopologyProcessFunction;
import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.domain.Topology;
import com.github.kvn299.model.events.UnifiedNdtEvent;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.internal.VirtualHopEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.OffsetResetStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;

public class DataStreamJob {
    // TODO: Use rocksDB backend for prod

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
                .setStartingOffsets(OffsetsInitializer.committedOffsets((OffsetResetStrategy.EARLIEST)))
                .setValueOnlyDeserializer(new GnmiEventArrayDeserializationSchema())
                .build();

        WatermarkStrategy<GnmiEvent[]> watermarkStrategy = WatermarkStrategy
                .<GnmiEvent[]>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withTimestampAssigner((eventArray, previousElementTimestamp) -> {
                    if (eventArray != null && eventArray.length > 0) {
                        // All events in an array have the same timestamp
                        // Timestamps are already in milliseconds as required by Flink (converted in deserializer)
                        return eventArray[0].getTimestamp();
                    }
                    return previousElementTimestamp;
                });

        DataStream<GnmiEvent[]> telemetryEventArrays = env.fromSource(
                kafkaTelemetrySource,
                watermarkStrategy,
                "Kafka Telemetry Source"
        );

        DataStream<GnmiEvent[]> stateEventArrays = env.fromSource(
                kafkaStateSource,
                watermarkStrategy,
                "Kafka State Source"
        );

        DataStream<GnmiEvent[]> topologyEventArrays = env.fromSource(
                kafkaTopologySource,
                watermarkStrategy,
                "Kafka Topology Source"
        );

        // Flatten the arrays of events into individual events
        DataStream<GnmiEvent> telemetryEventStream = telemetryEventArrays.flatMap(new FlatMapFunction<GnmiEvent[], GnmiEvent>() {
            @Override
            public void flatMap(GnmiEvent[] eventArray, Collector<GnmiEvent> out) {
                for (GnmiEvent event : eventArray) {
                    out.collect(event);
                }
            }
        });

        DataStream<GnmiEvent> stateEventStream = stateEventArrays.flatMap(new FlatMapFunction<GnmiEvent[], GnmiEvent>() {
            @Override
            public void flatMap(GnmiEvent[] eventArray, Collector<GnmiEvent> out) {
                for (GnmiEvent event : eventArray) {
                    out.collect(event);
                }
            }
        });

        DataStream<GnmiEvent> topologyEventStream = topologyEventArrays.flatMap(new FlatMapFunction<GnmiEvent[], GnmiEvent>() {
            @Override
            public void flatMap(GnmiEvent[] eventArray, Collector<GnmiEvent> out) {
                for (GnmiEvent event : eventArray) {
                    out.collect(event);
                }
            }
        });

        final MapStateDescriptor<String, Timestamped<Topology>> topologyStateDescriptor = new MapStateDescriptor<>(
                "topology-broadcast-state",
                Types.STRING,
                TypeInformation.of(new TypeHint<Timestamped<Topology>>() {})
        );

        // Build the topology graph in a centralized manner and broadcast to all downstream subtasks
        // Force non-parallel execution to ensure a single, consistent global topology graph is built
        BroadcastStream<Timestamped<Topology>> topologyBroadcastStream = topologyEventStream
                .process(new TopologyProcessFunction())
                .setParallelism(1)
                .broadcast(topologyStateDescriptor);


        DataStream<UnifiedNdtEvent> telemetryUnifiedEventStream = telemetryEventStream
                .map(telemetryEvent -> (UnifiedNdtEvent) telemetryEvent)
                .returns(TypeInformation.of(new TypeHint<UnifiedNdtEvent>(){}));

        DataStream<UnifiedNdtEvent> stateUnifiedEventStream = stateEventStream
                .map(stateEvent -> (UnifiedNdtEvent) stateEvent)
                .returns(TypeInformation.of(new TypeHint<UnifiedNdtEvent>(){}));


        KeyedStream<UnifiedNdtEvent, String> keyedDeviceStream = stateUnifiedEventStream
                .union(telemetryUnifiedEventStream)
                .keyBy(UnifiedNdtEvent::getNodeId);

        SingleOutputStreamOperator<VirtualHopEvent> virtualHopEventStream = keyedDeviceStream
                .connect(topologyBroadcastStream)
                .process(new DeviceTwinProcessFunction());

        // Execute program, beginning computation
        env.execute("Flink Java API Skeleton");
    }
}
