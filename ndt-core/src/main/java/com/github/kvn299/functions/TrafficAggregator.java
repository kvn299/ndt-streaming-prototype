package com.github.kvn299.functions;

import com.github.kvn299.model.events.input.SflowEvent;
import com.github.kvn299.model.events.internal.MicroFlowEvent;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;

@Slf4j
public class TrafficAggregator {

    @Getter
    @Setter
    @NoArgsConstructor
    @AllArgsConstructor
    public static class SflowAccumulator {
        private long sumBytes;
        private long count;
        private int lastSamplingRate;
        private long lastIngressIfIndex;
        private long lastEgressIfIndex;
        private String lastSrcMac;
        private String lastDstMac;
        private String lastProtocol;
        private String lastSrcIp;
        private String lastDstIp;
        private int lastSrcPort;
        private int lastDstPort;
        private String lastNodeId;
    }

    /**
     * Aggregates SflowEvents into an SflowAccumulator.
     * Implements "Last Sample Wins" for metadata fields.
     */
    public static class SflowAggregateFunction implements AggregateFunction<SflowEvent, SflowAccumulator, SflowAccumulator> {

        @Override
        public SflowAccumulator createAccumulator() {
            return new SflowAccumulator();
        }

        @Override
        public SflowAccumulator add(SflowEvent event, SflowAccumulator acc) {
            log.debug("[AGGREGATOR] Adding sFlow event to window: nodeId={}, flowId={}, count={}", 
                    event.getNodeId(), event.getFlowId(), (acc.getCount() + 1));
            acc.setSumBytes(acc.getSumBytes() + event.getPacketBytes());
            acc.setCount(acc.getCount() + 1);

            // Last Sample Wins for metadata
            acc.setLastSamplingRate(event.getSamplingRate());
            acc.setLastIngressIfIndex(event.getIngressIfIndex());
            acc.setLastEgressIfIndex(event.getEgressIfIndex());
            acc.setLastSrcMac(event.getSrcMac());
            acc.setLastDstMac(event.getDstMac());

            // Store flow attributes explicitly in the accumulator.
            // While these are part of the composite Key string ("nodeId|flowId", e.g. "srl1|10.0.0.1|..."), parsing them
            // back from the string in the WindowFunction is brittle and adds CPU overhead.
            acc.setLastProtocol(event.getProtocol());
            acc.setLastSrcIp(event.getSrcIp());
            acc.setLastDstIp(event.getDstIp());
            acc.setLastSrcPort(event.getSrcPort());
            acc.setLastDstPort(event.getDstPort());
            acc.setLastNodeId(event.getNodeId());

            return acc;
        }

        @Override
        public SflowAccumulator getResult(SflowAccumulator acc) {
            return acc;
        }

        /**
         * Since keyed tumbling windows are used, each event is assigned to exactly one non-overlapping window and each
         * (key, window) has a single, local accumulator. This means that the merge method should never get called.
         */
        @Override
        public SflowAccumulator merge(SflowAccumulator a, SflowAccumulator b) {
            a.setSumBytes(a.getSumBytes() + b.getSumBytes());
            a.setCount(a.getCount() + b.getCount());

            // For merge, take metadata from acc b -> does not matter
            a.setLastSamplingRate(b.getLastSamplingRate());
            a.setLastIngressIfIndex(b.getLastIngressIfIndex());
            a.setLastEgressIfIndex(b.getLastEgressIfIndex());
            a.setLastSrcMac(b.getLastSrcMac());
            a.setLastDstMac(b.getLastDstMac());

            a.setLastProtocol(b.getLastProtocol());
            a.setLastSrcIp(b.getLastSrcIp());
            a.setLastDstIp(b.getLastDstIp());
            a.setLastSrcPort(b.getLastSrcPort());
            a.setLastDstPort(b.getLastDstPort());
            a.setLastNodeId(b.getLastNodeId());

            return a;
        }
    }


    /**
     * This function is called when the window is closed.
     * It receives the final accumulator produced by the AggregateFunction and has access to the window context
     * (key, window start/end, watermark) and outputs the MicroFlowEvent.
     */
    public static class SflowWindowFunction extends ProcessWindowFunction<SflowAccumulator, MicroFlowEvent, String, TimeWindow> {
        @Override
        public void process(String key, Context context, Iterable<SflowAccumulator> elements, Collector<MicroFlowEvent> out) {
            log.debug("[WINDOW_FUNCTION] Processing window: key={}, windowStart={}, windowEnd={}, currentWatermark={}", 
                    key, context.window().getStart(), context.window().getEnd(), context.currentWatermark());
            SflowAccumulator acc = elements.iterator().next();

            long estimatedBytes = acc.getSumBytes() * acc.getLastSamplingRate();
            long estimatedPackets = acc.getCount() * acc.getLastSamplingRate();

            // Reconstruct the flowId using the explicit values from the accumulator.
            // This avoids string parsing logic on the composite Flink key ("nodeId|flowId").
            String flowId = String.format("%s|%d|%s|%d|%s",
                    acc.getLastSrcIp(), acc.getLastSrcPort(),
                    acc.getLastDstIp(), acc.getLastDstPort(),
                    acc.getLastProtocol());

            MicroFlowEvent microFlow = MicroFlowEvent.builder()
                    .flowId(flowId)
                    .nodeId(acc.getLastNodeId())
                    .srcIp(acc.getLastSrcIp())
                    .dstIp(acc.getLastDstIp())
                    .srcPort(acc.getLastSrcPort())
                    .dstPort(acc.getLastDstPort())
                    .protocol(acc.getLastProtocol())
                    .estimatedBytes(estimatedBytes)
                    .estimatedPackets(estimatedPackets)
                    .sampleCount(acc.getCount())
                    .ingressIfIndex(acc.getLastIngressIfIndex())
                    .egressIfIndex(acc.getLastEgressIfIndex())
                    .srcMac(acc.getLastSrcMac())
                    .dstMac(acc.getLastDstMac())
                    .windowStart(context.window().getStart())
                    .windowEnd(context.window().getEnd())
                    .build();

            out.collect(microFlow);
        }
    }
}
