package com.github.kvn299.functions;

import com.github.kvn299.model.common.Timestamped;
import com.github.kvn299.model.domain.*;
import com.github.kvn299.model.events.UnifiedNdtEvent;
import com.github.kvn299.model.events.input.GnmiEvent;
import com.github.kvn299.model.events.input.InterfaceEvent;
import com.github.kvn299.model.events.input.PlatformEvent;
import com.github.kvn299.model.events.input.config.*;
import com.github.kvn299.model.events.input.monitoring.IcmpStatsEvent;
import com.github.kvn299.model.events.internal.MicroFlowEvent;
import com.github.kvn299.model.events.internal.VirtualHopEvent;
import lombok.extern.slf4j.Slf4j;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.*;
import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.api.common.typeinfo.Types;
import org.apache.flink.streaming.api.functions.co.KeyedBroadcastProcessFunction;
import org.apache.flink.util.Collector;

import java.time.Duration;

/**
 * Central processing unit for all events related to a specific network device.
 * <p>
 * Note on why the state is fine-grained like this:
 * Using multiple, specific state objects allows for fine-grained, efficient updates. When a single value changes, only
 * the corresponding state object needs to be read, modified and written back. If a single, large state was used, e.g. ValueState<DeviceFullState>,
 * the advantage would be encapsulation but at the cost of performance/efficiency/scalability: Any minor change would force Flink to read, deserialize,
 * update, re-serialize and write back the ENTIRE large state object. This is not only inefficient in itself but would also negatively impact checkpoint size.
 * <p>
 * The pattern used in TopologyProcessFunction of using a local variable to store the state until a snapshot is taken, is not possible here.
 * Since an instance variable is shared among all keys handled by a single subtask (same operator instance), it would mix the state of
 * multiple keys and break key isolation. Flink’s keyed state is automatically partitioned per key by the runtime, guaranteeing consistency and fault tolerance across checkpoints.
 * <p>
 * Manually keeping a Map<Key, State> inside the operator to emulate keyed state is also not a valid alternative:
 * Even if that map is manually checkpoint: During rescaling or recovery, Flink would have no way to redistribute the per-key data correctly across subtasks.
 * Flink's makes sure that keyed state is isolated per-key, scales with respect to the partitioning and is efficiently redistributed.
 */
@Slf4j
public class DeviceTwinProcessFunction extends KeyedBroadcastProcessFunction<String, UnifiedNdtEvent, Timestamped<Topology>, VirtualHopEvent> {
    // TODO: SIND WATERMARKS EIN PROBLEM WEGEN TIMESTAMPS BEI VHE?

    private static final String TOPOLOGY_KEY = "topology";

    private final MapStateDescriptor<String, Timestamped<Topology>> topologyStateDescriptor = new MapStateDescriptor<>(
            "topology-broadcast-state",
            Types.STRING,
            TypeInformation.of(new TypeHint<Timestamped<Topology>>() {})
    );

    // Route Table:
    // The route table cannot be held as a single POJO/class because its components (routes, next-hop-groups, next-hops) as independent,
    // asynchronous gNMI events. These updates have to be processed into separate MapStates to handle out-of-order arrival and
    // build a consistent view.
    // In principle, the networkInstanceName should also be considered and the map be built from ForwardingEntry objects per network instance.
    // However, since this project uses only the default network instance, that logic is omitted here.
    // 1. ipv4EntryPrefix -> ForwardingEntry
    private transient MapState<String, ForwardingEntry> prefixToForwardingEntry;
    // 2. nextHopGroupIndex -> NextHopGroup
    private transient MapState<Long, NextHopGroup> nextHopGroupIdToNextHopGroup;
    // 3. nextHopIndex -> NextHop
    private transient MapState<Long, NextHop> nextHopIdToNextHop;

    // Interface state (with nested Subinterfaces):
    // interfaceName -> InterfaceReport
    private transient MapState<String, InterfaceReport> interfaceNameToReport;

    // Lookup for sFlow ifIndex mapping:
    // sFlow packets reference interfaces by ifIndex (e.g., "out_if" field). While ifIndex is stored in InterfaceReport,
    // this separate MapState provides O(1) lookup without reading full InterfaceReports from State.
    // Note: ifIndex is stable (rarely changes), timestamp probably not needed but kept for consistency.
    private transient MapState<Long, Timestamped<String>> ifIndexToName;

    // System:
    private transient ValueState<SystemIdentity> systemIdentity;

    // Platform Monitoring (per control slot):
    // controlSlot -> PlatformMetrics
    private transient MapState<String, PlatformMetrics> controlSlotToPlatformMetrics;

    // ICMP Statistics (per ICMP type):
    // type -> IcmpStats
    private transient MapState<String, IcmpStats> icmpTypeToIcmpStats;

    // Flow tracking (per flowId):
    // flowId -> FlowContext
    private transient MapState<String, FlowContext> activeFlows;

    @Override
    public void open(OpenContext openContext) throws Exception {
        super.open(openContext);
        initRouteTableStates();
        initInterfaceReportState();
        initIfIndexLookupState();
        initSystemIdentityState();
        initPlatformMetricsState();
        initIcmpStatsState();
        initActiveFlowsState();
    }


    @Override
    public void processBroadcastElement(
            Timestamped<Topology> topology,
            KeyedBroadcastProcessFunction<String, UnifiedNdtEvent, Timestamped<Topology>, VirtualHopEvent>.Context ctx,
            Collector<VirtualHopEvent> out
    ) throws Exception {
        log.debug("processBroadcastElement - Topology update: timestamp={}", topology.getTimestampNs());

        // Store topology update in broadcast state
        // Using a single key map since there's only one global topology but broadcast state is map-based
        ctx.getBroadcastState(topologyStateDescriptor).put(TOPOLOGY_KEY, topology);
    }

    @Override
    public void processElement(
            UnifiedNdtEvent unifiedNdtEvent,
            KeyedBroadcastProcessFunction<String, UnifiedNdtEvent, Timestamped<Topology>, VirtualHopEvent>.ReadOnlyContext ctx,
            Collector<VirtualHopEvent> out
    ) throws Exception {
        log.debug("processElement - Event type: {}, nodeId: {}, timestamp: {}",
                unifiedNdtEvent.getClass().getSimpleName(), unifiedNdtEvent.getNodeId(), unifiedNdtEvent.getTimestamp());

        Timestamped<Topology> topology = ctx.getBroadcastState(topologyStateDescriptor).get(TOPOLOGY_KEY);

        if (unifiedNdtEvent instanceof GnmiEvent gnmiEvent) {
            processEvent(gnmiEvent);
        } else if (unifiedNdtEvent instanceof MicroFlowEvent microFlowEvent) {
            processMicroFlowEvent(microFlowEvent, topology, ctx, out);
        } else if (unifiedNdtEvent instanceof VirtualHopEvent virtualHopEvent) {
            // TODO: Add handling for VHE
            log.warn("VHE received: flowId={}, source={}, target={}, srcIp={}, dstIp={}, srcPort={}, dstPort={}, protocol={}, timestamp={}, bytes={}, packets={}, egressIf={}",
                    virtualHopEvent.getFlowId(),
                    virtualHopEvent.getSourceNodeId(),
                    virtualHopEvent.getTargetNodeId(),
                    virtualHopEvent.getSrcIp(),
                    virtualHopEvent.getDstIp(),
                    virtualHopEvent.getSrcPort(),
                    virtualHopEvent.getDstPort(),
                    virtualHopEvent.getProtocol(),
                    virtualHopEvent.getTimestamp(),
                    virtualHopEvent.getEstimatedBytes(),
                    virtualHopEvent.getEstimatedPackets(),
                    virtualHopEvent.getEgressInterface());
        }
    }

    private void processEvent(GnmiEvent gnmiEvent) throws Exception {
        // Route table related events
        if (gnmiEvent instanceof AftIpv4EntryEvent
                || gnmiEvent instanceof RouteTableNextHopGroupEvent
                || gnmiEvent instanceof RouteTableNextHopEvent) {
            updateRouteTable(gnmiEvent);
        }
        // Interface/Subinterface related events
        else if (gnmiEvent instanceof InterfaceEvent) {
            updateInterfaceReport(gnmiEvent);
        }
        // System related events
        else if (gnmiEvent instanceof SystemNameEvent event) {
            updateSystemIdentity(event);
        }
        // Platform related events
        else if (gnmiEvent instanceof PlatformEvent) {
            updatePlatformMetrics(gnmiEvent);
        }
        // ICMP related events
        else if (gnmiEvent instanceof IcmpStatsEvent event) {
            updateIcmpStats(event);
        }
    }

    private void updateRouteTable(GnmiEvent gnmiEvent) throws Exception {
        if (gnmiEvent instanceof AftIpv4EntryEvent event) {
            String ipv4EntryPrefix = event.getIpv4EntryPrefix();
            ForwardingEntry forwardingEntry = prefixToForwardingEntry.get(ipv4EntryPrefix);
            if (forwardingEntry == null) {
                forwardingEntry = new ForwardingEntry();
                forwardingEntry.setInitialImmutableValues(event);
            }
            forwardingEntry.apply(event);
            prefixToForwardingEntry.put(ipv4EntryPrefix, forwardingEntry);
        } else if (gnmiEvent instanceof RouteTableNextHopGroupEvent event) {
            Long nextHopGroupIndex = event.getNextHopGroupIndex();
            NextHopGroup nextHopGroup = nextHopGroupIdToNextHopGroup.get(nextHopGroupIndex);
            if (nextHopGroup == null) {
                nextHopGroup = new NextHopGroup();
                nextHopGroup.setInitialImmutableValues(event);
            }
            nextHopGroup.apply(event);
            nextHopGroupIdToNextHopGroup.put(nextHopGroupIndex, nextHopGroup);
        } else if (gnmiEvent instanceof RouteTableNextHopEvent event) {
            Long nextHopIndex = event.getNextHopIndex();
            NextHop nextHop = nextHopIdToNextHop.get(nextHopIndex);
            if (nextHop == null) {
                nextHop = new NextHop();
                nextHop.setInitialImmutableValues(event);
            }
            nextHop.apply(event);
            nextHopIdToNextHop.put(nextHopIndex, nextHop);
        }
    }

    private void updateInterfaceReport(GnmiEvent gnmiEvent) throws Exception {
        if (!(gnmiEvent instanceof InterfaceEvent event)) {
            throw new IllegalArgumentException("Expected InterfaceEvent, got: " + gnmiEvent.getClass());
        }
        String interfaceName = event.getInterfaceName();
        InterfaceReport interfaceReport = interfaceNameToReport.get(interfaceName);
        if (interfaceReport == null) {
            interfaceReport = new InterfaceReport();
            interfaceReport.setInitialImmutableValues(event);
        }
        interfaceReport.apply(gnmiEvent);
        interfaceNameToReport.put(interfaceName, interfaceReport);

        // Update ifIndex lookup for fast sFlow packet mapping
        if (gnmiEvent instanceof InterfaceIfIndexEvent ifIndexEvent && ifIndexEvent.getIfIndex() != null) {
            Long ifIndex = ifIndexEvent.getIfIndex();
            Timestamped<String> current = ifIndexToName.get(ifIndex);
            Timestamped<String> updated = Timestamped.updateOrCreate(current, interfaceName, ifIndexEvent.getTimestamp());
            ifIndexToName.put(ifIndex, updated);
        }
    }

    private void updateSystemIdentity(SystemNameEvent event) throws Exception {
        SystemIdentity identity = systemIdentity.value();
        if (identity == null) {
            identity = new SystemIdentity();
        }
        identity.apply(event);
        systemIdentity.update(identity);
    }

    private void updatePlatformMetrics(GnmiEvent gnmiEvent) throws Exception {
        if (!(gnmiEvent instanceof PlatformEvent event)) {
            throw new IllegalArgumentException("Expected PlatformEvent, got: " + gnmiEvent.getClass());
        }
        String controlSlot = event.getControlSlot();
        PlatformMetrics metrics = controlSlotToPlatformMetrics.get(controlSlot);
        if (metrics == null) {
            metrics = new PlatformMetrics();
            metrics.setInitialImmutableValues(event);
        }
        metrics.apply(gnmiEvent);
        controlSlotToPlatformMetrics.put(controlSlot, metrics);
    }

    private void updateIcmpStats(IcmpStatsEvent event) throws Exception {
        String icmpType = event.getType().getValue();
        IcmpStats stats = icmpTypeToIcmpStats.get(icmpType);
        if (stats == null) {
            stats = new IcmpStats();
            stats.setInitialImmutableValues(event);
        }
        stats.apply(event);
        icmpTypeToIcmpStats.put(icmpType, stats);
    }

    private void initRouteTableStates() {
        MapStateDescriptor<String, ForwardingEntry> forwardingEntryDescriptor = new MapStateDescriptor<>(
                "prefix-to-forwarding-entry",
                Types.STRING,
                TypeInformation.of(ForwardingEntry.class)
        );
        prefixToForwardingEntry = getRuntimeContext().getMapState(forwardingEntryDescriptor);

        MapStateDescriptor<Long, NextHopGroup> nextHopGroupDescriptor = new MapStateDescriptor<>(
                "nexthopgroup-id-to-nexthopgroup",
                Types.LONG,
                TypeInformation.of(NextHopGroup.class)
        );
        nextHopGroupIdToNextHopGroup = getRuntimeContext().getMapState(nextHopGroupDescriptor);

        MapStateDescriptor<Long, NextHop> nextHopDescriptor = new MapStateDescriptor<>(
                "nexthop-id-to-nexthop",
                Types.LONG,
                TypeInformation.of(NextHop.class)
        );
        nextHopIdToNextHop = getRuntimeContext().getMapState(nextHopDescriptor);
    }

    private void initInterfaceReportState() {
        MapStateDescriptor<String, InterfaceReport> interfaceReportDescriptor = new MapStateDescriptor<>(
                "interface-name-to-report",
                Types.STRING,
                TypeInformation.of(InterfaceReport.class)
        );
        interfaceNameToReport = getRuntimeContext().getMapState(interfaceReportDescriptor);
    }

    private void initIfIndexLookupState() {
        MapStateDescriptor<Long, Timestamped<String>> ifIndexLookupDescriptor = new MapStateDescriptor<>(
                "ifindex-to-interface-name",
                Types.LONG,
                TypeInformation.of(new TypeHint<Timestamped<String>>() {})
        );
        ifIndexToName = getRuntimeContext().getMapState(ifIndexLookupDescriptor);
    }

    private void initSystemIdentityState() {
        ValueStateDescriptor<SystemIdentity> systemIdentityDescriptor = new ValueStateDescriptor<>(
                "system-identity",
                TypeInformation.of(SystemIdentity.class)
        );
        systemIdentity = getRuntimeContext().getState(systemIdentityDescriptor);
    }

    private void initPlatformMetricsState() {
        MapStateDescriptor<String, PlatformMetrics> platformMetricsDescriptor = new MapStateDescriptor<>(
                "control-slot-to-platform-metrics",
                Types.STRING,
                TypeInformation.of(PlatformMetrics.class)
        );
        controlSlotToPlatformMetrics = getRuntimeContext().getMapState(platformMetricsDescriptor);
    }

    private void initIcmpStatsState() {
        MapStateDescriptor<String, IcmpStats> icmpStatsDescriptor = new MapStateDescriptor<>(
                "icmp-type-to-icmp-stats",
                Types.STRING,
                TypeInformation.of(IcmpStats.class)
        );
        icmpTypeToIcmpStats = getRuntimeContext().getMapState(icmpStatsDescriptor);
    }

    private void initActiveFlowsState() {
        MapStateDescriptor<String, FlowContext> activeFlowsDescriptor = new MapStateDescriptor<>(
                "flow-id-to-flow-context",
                Types.STRING,
                TypeInformation.of(FlowContext.class)
        );

        /*
         * State Cleanup Strategy: TTL (Time-To-Live)
         *
         * Problem:
         *   sFlow/UDP traffic does not have explicit "End of Flow" signal (like TCP FIN).
         *   Without cleanup, the state would grow indefinitely -> Memory leak
         * Solution:
         *   Use Flink's State TTL to automatically remove inactive flows to prevent memory leaks.
         * Reasoning:
         *   Due ot the sampling nature of sFlow, a flow might not generate a sample for several windows (gaps).
         *   A lenient duration (e.g. 2 minutes) prevents the state from discarding and re-creating flowContexts.
         *   Also, a premature expiration would cause a continuing flow to be misinterpreted as a new flow. This
         *   would lead to inaccurate correlations as part of the Traffic Composition Report -> the flow's contribution
         *   to the current gNMI monitoring window would be underestimated.
         * Why not use event time timers?:
         *   Ideally, event time would be used to handle out-of-order or historical data. However, Flink's native
         *   State TTL operates on processing time, not event time. Implementing cleanup via event time would require
         *   registering a manual timer object for every single active Flow ID.
         *   For high-traffic networks with millions of flows, this would cause a massive CPU and memory overhead.
         * Downside (scenario system lag/backpressure):
         *   Although the upstream TrafficAggregator drops late raw packets via watermarks, a valid MicroFlowEvent
         *   might arrive with significant delay due to system backpressure.
         *   If this delay exceeds the TTL duration (2 minutes):
         *     1. The previous FlowContext expires and is cleared.
         *     2. The delayed event triggers the creation of a new context ("zombie flow").
         *     3. Result: Traffic volume from the past is incorrectly attributed to the current reporting interval in
         *                the traffic composition report.
         * Decision:
         *   Since the NDT focuses on near real-time monitoring, the gap between processing time and event time should
         *   usually be small, making this trade-off acceptable. Performance is prioritized over handling these edge cases.
         *   We basically accept that extremely delayed events/packets appear as flow-fragments in the reporting fitting the theme of this NDT's
         *   approximation/abstraction/eventual consistency.
         * Idea:
         *   Maybe something like this is possible:
         *   long currentWatermark = ctx.timerService().currentWatermark();
         *   if (event.getTimestamp() < currentWatermark - TOLERANCE) {
         *       // Event is way too old -> ignore!
         *       return;
         *   }
         */
        StateTtlConfig ttlConfig = StateTtlConfig
                .newBuilder(Duration.ofMinutes(2))
                .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                .build();

        activeFlowsDescriptor.enableTimeToLive(ttlConfig);
        activeFlows = getRuntimeContext().getMapState(activeFlowsDescriptor);
    }

    private void processMicroFlowEvent(
            MicroFlowEvent microFlowEvent,
            Timestamped<Topology> topology,
            KeyedBroadcastProcessFunction<String, UnifiedNdtEvent, Timestamped<Topology>, VirtualHopEvent>.ReadOnlyContext ctx,
            Collector<VirtualHopEvent> out
    ) throws Exception {
        String flowId = microFlowEvent.getFlowId();

        // 1. State Update (Aggregation for traffic composition report)
        FlowContext flowContext = activeFlows.get(flowId);
        if (flowContext == null) {
            flowContext = new FlowContext();
            flowContext.setFlowId(flowId);
            flowContext.setFirstSeenTimestamp(microFlowEvent.getWindowStart());
        }

        flowContext.setTotalBytes(flowContext.getTotalBytes() + microFlowEvent.getEstimatedBytes());
        flowContext.setTotalPackets(flowContext.getTotalPackets() + microFlowEvent.getEstimatedPackets());
        flowContext.setLastSeenTimestamp(microFlowEvent.getWindowEnd());

        activeFlows.put(flowId, flowContext);

        // 2. Timer Handling (Validation)
        /*
         * Design decision: Single timer per flow at a time (no parallel timers triggered by multiple VHE)
         * Reasoning:
         * 1. Efficiency:
         *    High-traffic flows generate a continuous stream of MicroFlowEvents. Registering and managing a timer for
         *    each event would create significant overhead in Flink's internal timer service.
         * 2. Handling sampling gaps:
         *    Even though raw sFlow samples are aggregated into MicroFlows by the TrafficAggregator, empty windows can
         *    occur due to the probabilistic nature of sFlow. Checking for strict continuity of every expected MicroFlow
         *    would lead to false positives.
         * 3. Detection capability:
         *    The validation checks for general path continuity. If at least one MicroFlow arrives before the timer expires,
         *    the path is considered functional. A timeout indicates persistent issues such as link failures, silent drops,
         *    or a failure of the sFlow agent on the device or the link used for this communication (reporting gaps).
         *    However, every newly arrived VHE creates a new timer, if no timer is running. This poses as a kind of heartbeat,
         *    that continuously poses/renews an expectation of traffic.
         * 4. Ambiguity of 1:1 mapping when using multiple parallel timers per flow:
         *    It's logically difficult to determine which specific MicroFlowEvent "answers" which specific VirtualHopEvent.
         *    Since sFlow is probabilistic and packets are aggregated into windows in this system, incoming MicroFlows don't
         *    carry a transaction ID or something similar that links them to a specific event of the predecessor. Attempting to
         *    match them would lead to sync. errors and false alarms when sampling gaps occur. A single "flow active" state is
         *    the only robust representation.
         */
        if (flowContext.getValidationTimerTimestamp() > 0) {
            ctx.timerService().deleteEventTimeTimer(flowContext.getValidationTimerTimestamp());
            flowContext.setValidationTimerTimestamp(0);
            activeFlows.put(flowId, flowContext);
        }

        // 3. Determine Real Next-Hop (only possible if the mapping of ifIndex to the neighbor's nodeId is possible/present)
        long egressIfIndex = microFlowEvent.getEgressIfIndex();

        // Mapping 1: ifIndex -> Interface Name (O(1) lookup via dedicated state)
        Timestamped<String> egressInterfaceNameTimestamped = ifIndexToName.get(egressIfIndex);
        if (egressInterfaceNameTimestamped == null || egressInterfaceNameTimestamped.getValue() == null) {
            log.warn("Mapping for egressIfIndex {} missing - dropping MicroFlowEvent for flowId={}",
                    egressIfIndex, flowId);
            return;
        }

        String egressInterfaceName = egressInterfaceNameTimestamped.getValue();

        // Mapping 2: Interface Name -> Neighbor (via Topology)
        if (topology == null || topology.getValue() == null) {
            log.warn("Topology not available - dropping MicroFlowEvent for flowId={}", flowId);
            return;
        }

        String currentNodeId = microFlowEvent.getNodeId();
        RouterInfo routerInfo = topology.getValue().getRouterInfoMap().get(currentNodeId);
        if (routerInfo == null) {
            log.warn("RouterInfo not found for nodeId={} - dropping MicroFlowEvent for flowId={}",
                    currentNodeId, flowId);
            return;
        }

        InterfaceInfo interfaceInfo = routerInfo.getInterfaceInfoMap().get(egressInterfaceName);
        if (interfaceInfo == null) {
            log.warn("InterfaceInfo not found for interface={} on nodeId={} - dropping MicroFlowEvent for flowId={}",
                    egressInterfaceName, currentNodeId, flowId);
            return;
        }

        // Get the first neighbor (assuming single neighbor per interface in point-to-point links in this prototype setup)
        if (interfaceInfo.getNeighborInfoMap().isEmpty()) {
            log.warn("No neighbor found for interface={} on nodeId={} - maybe edge port, dropping MicroFlowEvent for flowId={}",
                    egressInterfaceName, currentNodeId, flowId);
            return;
        }

        // Get the first (and in this setup only) neighbor
        // In this setup the systemName is the same as the nodeId
        NeighborInfo neighbor = interfaceInfo.getNeighborInfoMap().values().iterator().next();
        String targetNodeId = neighbor.getSystemName();
        if (targetNodeId == null || targetNodeId.isBlank()) {
            log.warn("No nodeId (targetNodeId/systemName) found for neighbor with neighbor/chassis-id={} on interface={} on nodeId={} - maybe edge port, dropping MicroFlowEvent for flowId={}",
                    neighbor.getNeighborId(), egressInterfaceName, currentNodeId, flowId);
            return;
        }

        // 4. Send VHE
        VirtualHopEvent vhe = VirtualHopEvent.builder()
                .sourceNodeId(currentNodeId)
                .targetNodeId(targetNodeId)
                .flowId(flowId)
                .srcIp(microFlowEvent.getSrcIp())
                .dstIp(microFlowEvent.getDstIp())
                .srcPort(microFlowEvent.getSrcPort())
                .dstPort(microFlowEvent.getDstPort())
                .protocol(microFlowEvent.getProtocol())
                .timestamp(microFlowEvent.getWindowEnd())
                .estimatedBytes(microFlowEvent.getEstimatedBytes())
                .estimatedPackets(microFlowEvent.getEstimatedPackets())
                .egressInterface(egressInterfaceName)
                .build();

        log.debug("Forwarding VHE: flowId={}, source={}, target={}, bytes={}",
                flowId, currentNodeId, targetNodeId, vhe.getEstimatedBytes());
        
        out.collect(vhe);
    }
}
