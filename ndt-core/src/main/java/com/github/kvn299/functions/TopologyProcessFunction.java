package com.github.kvn299.functions;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.domain.Topology;
import com.github.kvn299.model.events.input.GnmiEvent;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;

public class TopologyProcessFunction extends ProcessFunction<GnmiEvent, Timestamped<Topology>> implements CheckpointedFunction {

    private static final Logger LOG = LoggerFactory.getLogger(TopologyProcessFunction.class);

    // Local state
    private Timestamped<Topology> topology;

    // Operator state for checkpointing
    // Handle to the state backend - transient: doesn't need to be serde
    private transient ListState<Timestamped<Topology>> topologyState;

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<Timestamped<Topology>> descriptor =
                new ListStateDescriptor<>("topology-state", TypeInformation.of(new TypeHint<Timestamped<Topology>>() {}));

        topologyState = context.getOperatorStateStore().getListState(descriptor);

        if (context.isRestored()) {
            topology = getTopologyFromState();
            LOG.info("Restored topology timestampNs={}", topology == null ? "null" : topology.getTimestampNs());
        }
    }

    @Override
    public void processElement(GnmiEvent gnmiEvent, ProcessFunction<GnmiEvent, Timestamped<Topology>>.Context ctx, Collector<Timestamped<Topology>> out) {
        long eventTs = gnmiEvent.getTimestamp();
        // TODO: Implement delete handling
        if (topology == null) {
            topology = new Timestamped<>(new Topology(), eventTs);
        }
        topology.getValue().apply(gnmiEvent);
        if (topology.isOlderThan(eventTs)) {
            topology.setTimestampNs(eventTs);
        }
        // TODO: Maybe need to use deep copy?
        out.collect(topology);
    }

    @Override
    public void snapshotState(FunctionSnapshotContext context) throws Exception {
        // Ensure only one element exists in the ListState at a time
        if (topology != null) {
            topologyState.clear(); //
            topologyState.add(topology); // TODO: might have to use deep copy depending on the state backend
        }
    }

    // Always returns the first object in the ListState because there should only be one Topology inside
    private Timestamped<Topology> getTopologyFromState() throws Exception {
        Iterator<Timestamped<Topology>> iterator = topologyState.get().iterator();
        return iterator.hasNext() ? iterator.next() : null;
    }
}
