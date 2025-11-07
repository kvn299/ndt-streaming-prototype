package com.github.kvn299.functions;

import com.github.kvn299.model.domain.Topology;
import com.github.kvn299.model.events.input.GnmiEvent;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.Iterator;

public class TopologyProcessFunction extends ProcessFunction<GnmiEvent, Topology> implements CheckpointedFunction {

    private static final Logger LOG = LoggerFactory.getLogger(TopologyProcessFunction.class);

    // Local state
    private Topology topology;

    // Operator state for checkpointing
    // Handle to the state backend - transient: doesn't need to be serde
    private transient ListState<Topology> topologyState;

    @Override
    public void initializeState(FunctionInitializationContext context) throws Exception {
        ListStateDescriptor<Topology> descriptor = new ListStateDescriptor<>("topology-state", Topology.class);

        topologyState = context.getOperatorStateStore().getListState(descriptor);

        if (context.isRestored()) {
            topology = getTopologyFromState();
        }
    }

    @Override
    public void processElement(GnmiEvent gnmiEvent, ProcessFunction<GnmiEvent, Topology>.Context ctx, Collector<Topology> out) {
        // TODO: Implement delete handling
        if (topology == null) {
            topology = new Topology();
        }
        topology.apply(gnmiEvent);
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
    private Topology getTopologyFromState() throws Exception {
        Iterator<Topology> iterator = topologyState.get().iterator();
        return iterator.hasNext() ? iterator.next() : null;
    }
}
