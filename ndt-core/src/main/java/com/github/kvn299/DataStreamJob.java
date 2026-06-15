package com.github.kvn299;

import com.github.kvn299.functions.DeviceTwinProcessFunction;
import com.github.kvn299.functions.TopologyProcessFunction;
import com.github.kvn299.functions.TrafficAggregator;
import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.domain.Topology;
import com.github.kvn299.model.events.UnifiedNdtEvent;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.SflowEvent;
import com.github.kvn299.model.events.internal.VirtualHopEvent;
import com.github.kvn299.serialization.GnmiEventArrayDeserializationSchema;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.FlatMapFunction;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.formats.json.JsonDeserializationSchema;
import org.apache.flink.formats.json.JsonSerializationSchema;
import org.apache.flink.streaming.api.datastream.BroadcastStream;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.KeyedStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.util.Collector;

import java.time.Duration;

@Slf4j
public class DataStreamJob {
    // TODO: Use rocksDB backend for prod

    public static void main(String[] args) throws Exception {
        // Sets up the execution environment, which is the main entry point to building Flink applications
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        env.enableCheckpointing(10000);

        KafkaSource<GnmiEvent[]> kafkaMonitoringSource = KafkaSource.<GnmiEvent[]>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("gnmi_monitoring")
                .setGroupId("flink-gnmi-monitoring-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new GnmiEventArrayDeserializationSchema())
                .build();

        KafkaSource<GnmiEvent[]> kafkaConfigSource = KafkaSource.<GnmiEvent[]>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("gnmi_config")
                .setGroupId("flink-gnmi-config-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new GnmiEventArrayDeserializationSchema())
                .build();

        KafkaSource<GnmiEvent[]> kafkaTopologySource = KafkaSource.<GnmiEvent[]>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("gnmi_topology")
                .setGroupId("flink-gnmi-topology-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new GnmiEventArrayDeserializationSchema())
                .build();

        WatermarkStrategy<GnmiEvent[]> watermarkStrategy = WatermarkStrategy
                .<GnmiEvent[]>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withIdleness(Duration.ofSeconds(10))
                .withTimestampAssigner((eventArray, previousElementTimestamp) -> {
                    if (eventArray != null && eventArray.length > 0) {
                        // All events in an array have the same timestamp
                        // Timestamps are already in milliseconds as required by Flink (converted in deserializer)
                        return eventArray[0].getTimestamp();
                    }
                    return previousElementTimestamp;
                });

        DataStream<GnmiEvent[]> monitoringEventArrays = env.fromSource(
                kafkaMonitoringSource,
                watermarkStrategy,
                "Kafka Monitoring Source"
        );

        DataStream<GnmiEvent[]> configEventArrays = env.fromSource(
                kafkaConfigSource,
                watermarkStrategy,
                "Kafka Config Source"
        ).setParallelism(1);

        DataStream<GnmiEvent[]> topologyEventArrays = env.fromSource(
                kafkaTopologySource,
                watermarkStrategy,
                "Kafka Topology Source"
        ).setParallelism(1);

        // Flatten the arrays of events into individual events
        DataStream<GnmiEvent> monitoringEventStream = monitoringEventArrays.flatMap(new FlatMapFunction<GnmiEvent[], GnmiEvent>() {
            @Override
            public void flatMap(GnmiEvent[] eventArray, Collector<GnmiEvent> out) {
                for (GnmiEvent event : eventArray) {
                    out.collect(event);
                }
            }
        });

        DataStream<GnmiEvent> configEventStream = configEventArrays.flatMap(new FlatMapFunction<GnmiEvent[], GnmiEvent>() {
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
        }).setParallelism(1);

        KafkaSource<SflowEvent> kafkaTrafficSource = KafkaSource.<SflowEvent>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("sflow_traffic")
                .setGroupId("flink-sflow-traffic-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(SflowEvent.class))
                .build();

        WatermarkStrategy<SflowEvent> sflowWatermarkStrategy = WatermarkStrategy
                .<SflowEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withIdleness(Duration.ofSeconds(10))
                .withTimestampAssigner((sflowEvent, recordTimestamp) -> sflowEvent.getTimestamp());

        DataStream<SflowEvent> sflowEventStream = env.fromSource(
                kafkaTrafficSource,
                sflowWatermarkStrategy,
                "Kafka sFlow Source"
        ).map(sflowEvent -> {
            log.warn("Received sFlow event: nodeId={}, flowId={}, etherType={}, timestamp={}",
                    sflowEvent.getNodeId(), sflowEvent.getFlowId(), sflowEvent.getEtherType(), sflowEvent.getTimestamp());
            return sflowEvent;
        }).filter(sflowEvent -> {
            boolean matches = "IPv4".equals(sflowEvent.getEtherType());
            if (!matches) {
                log.warn("Filtered out sFlow event with etherType={}", sflowEvent.getEtherType());
            }
            return matches;
        });

        KafkaSource<VirtualHopEvent> kafkaVirtualHopSource = KafkaSource.<VirtualHopEvent>builder()
                .setBootstrapServers("kafka:19092")
                .setTopics("virtual_hop_events")
                .setGroupId("flink-virtual-hop-consumer")
                .setStartingOffsets(OffsetsInitializer.latest())
                .setValueOnlyDeserializer(new JsonDeserializationSchema<>(VirtualHopEvent.class))
                .build();

        WatermarkStrategy<VirtualHopEvent> vheWatermarkStrategy = WatermarkStrategy
                .<VirtualHopEvent>forBoundedOutOfOrderness(Duration.ofSeconds(5))
                .withIdleness(Duration.ofSeconds(10))
                .withTimestampAssigner((vhe, recordTimestamp) -> vhe.getTimestamp());

        DataStream<VirtualHopEvent> virtualHopEventInputStream = env.fromSource(
                kafkaVirtualHopSource,
                vheWatermarkStrategy,
                "Kafka VirtualHop Source"
        );
        
        DataStream<UnifiedNdtEvent> microFlowEventStream = sflowEventStream
                .map(sflowEvent -> {
                    log.warn("sFlow event passed filter, entering aggregation: nodeId={}, flowId={}",
                            sflowEvent.getNodeId(), sflowEvent.getFlowId());
                    return sflowEvent;
                })
                .keyBy(sflowEvent -> sflowEvent.getNodeId() + "|" + sflowEvent.getFlowId())
                .window(TumblingEventTimeWindows.of(Duration.ofSeconds(10)))
                .aggregate(new TrafficAggregator.SflowAggregateFunction(), new TrafficAggregator.SflowWindowFunction())
                .map(microFlowEvent -> {
                    log.warn("MicroFlowEvent created from aggregation: nodeId={}, flowId={}",
                            microFlowEvent.getNodeId(), microFlowEvent.getFlowId());
                    return (UnifiedNdtEvent) microFlowEvent;
                })
                .returns(TypeInformation.of(new TypeHint<UnifiedNdtEvent>(){}));

        DataStream<UnifiedNdtEvent> virtualHopUnifiedEventStream = virtualHopEventInputStream
                .map(vhe -> (UnifiedNdtEvent) vhe)
                .returns(TypeInformation.of(new TypeHint<UnifiedNdtEvent>(){}));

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

        DataStream<UnifiedNdtEvent> monitoringUnifiedEventStream = monitoringEventStream
                .map(monitoringEvent -> (UnifiedNdtEvent) monitoringEvent)
                .returns(TypeInformation.of(new TypeHint<UnifiedNdtEvent>(){}));

        DataStream<UnifiedNdtEvent> configUnifiedEventStream = configEventStream
                .map(configEvent -> (UnifiedNdtEvent) configEvent)
                .returns(TypeInformation.of(new TypeHint<UnifiedNdtEvent>(){}));


        KeyedStream<UnifiedNdtEvent, String> keyedDeviceStream = configUnifiedEventStream
                .union(monitoringUnifiedEventStream, microFlowEventStream, virtualHopUnifiedEventStream)
                .keyBy(UnifiedNdtEvent::getNodeId);

        SingleOutputStreamOperator<VirtualHopEvent> virtualHopEventStream = keyedDeviceStream
                .connect(topologyBroadcastStream)
                .process(new DeviceTwinProcessFunction());

        KafkaSink<VirtualHopEvent> virtualHopEventSink = KafkaSink.<VirtualHopEvent>builder()
                .setBootstrapServers("kafka:19092")
                .setRecordSerializer(KafkaRecordSerializationSchema.<VirtualHopEvent>builder()
                        .setTopic("virtual_hop_events")
                        .setValueSerializationSchema(new JsonSerializationSchema<VirtualHopEvent>())
                        .build())
                .build();

        virtualHopEventStream.sinkTo(virtualHopEventSink);

        // Execute program, beginning computation
        env.execute("Network Digital Twin");
    }
}
